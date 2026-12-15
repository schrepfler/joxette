package com.joxette.compaction;

import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import com.joxette.recording.DuckLakeWriteChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

/**
 * Flushes the inlined rows of {@code lake.main} tables to Parquet, one table at a time, each under its compaction lock.
 *
 * <p>{@code ducklake_flush_inlined_data} rewrites a table's delete files in place and removes the old ones, so a
 * transaction holding that table's lock (a re-route chunk apply, a GDPR delete, a truncate) that still reads its older
 * snapshot would fail with "Cannot open file …-delete.parquet". Every flush path (threshold, cron, manual, topic
 * compact, both known-entities rebuilds) therefore goes through here: a table whose lock is held is skipped (its rows
 * stay inlined and readable, never an error) and flushed by a later run.
 *
 * <p>A flush that runs beside the recorders loses its commit whenever one of them inserts into the table before it
 * commits, which on object storage (a flush there uploads one file per partition it touches, seconds to a minute) is
 * every time while recording is continuous. So when a flush loses a conflict it can't win by retrying, and a
 * {@link PausedFlush} is set, the table is flushed once more as a write-channel maintenance task: recording of every
 * topic pauses for that flush, so it can't lose to this process's recorders (it can still lose to compaction,
 * retention or another process; that is not retried). A table whose paused flush took at least
 * {@link #RETRY_IF_ATTEMPT_UNDER_MS} is flushed that way straight away next time (an unpaused attempt would just lose
 * again); one whose paused flush was shorter goes back to unpaused flushes.
 *
 * <p>Statements run inside {@code synchronized(conn)}; the lock handling does not. Never call {@link #flush} on the
 * write channel's drain thread: a paused flush waits for that thread.
 */
public class InlinedFlusher {

    private static final Logger log = LoggerFactory.getLogger(InlinedFlusher.class);

    /** Outcome of one {@link #flush} call. */
    public record FlushResult(long rowsFlushed, List<String> skippedLocked, List<String> failed,
                              int conflictRetries, int pausedFlushes) {}

    /** One flush statement for one table; the seam lets a test inject commit conflicts. */
    @FunctionalInterface
    interface FlushCall {
        long flush(Connection conn, String table) throws SQLException;
    }

    /** Flushes one table with recording paused (a write-channel maintenance task); returns the rows flushed. */
    @FunctionalInterface
    public interface PausedFlush {
        long flush(String table) throws SQLException, InterruptedException;
    }

    /** How long a paused flush may wait for the drain to start it before it is withdrawn. */
    static final long PAUSED_START_WAIT_MS = 120_000;

    /** Attempts per table (the first plus retries) when the flush loses a DuckLake commit conflict. */
    static final int MAX_ATTEMPTS = 4;
    /** Sleep before the first retry; doubles per retry. */
    static final long FIRST_BACKOFF_MS = 100;
    /** A lost attempt is retried only if it took less than this; a slow loser would just lose again. */
    static final long RETRY_IF_ATTEMPT_UNDER_MS = 2_000;
    /** Upper bound on one table's time since its first attempt, including the next backoff, for a retry. */
    static final long MAX_RETRY_TIME_MS = 10_000;

    private final CompactionLockManager locks;
    private final FlushCall call;
    private final LongSupplier nanoTime;
    private volatile PausedFlush pausedFlush;
    /** Tables whose last paused flush was slow: their next flush pauses straight away. */
    private final Set<String> pauseFirst = ConcurrentHashMap.newKeySet();

    public InlinedFlusher(CompactionLockManager locks) {
        this(locks, InlinedFlusher::flushTable);
    }

    InlinedFlusher(CompactionLockManager locks, FlushCall call) {
        this(locks, call, System::nanoTime);
    }

    InlinedFlusher(CompactionLockManager locks, FlushCall call, LongSupplier nanoTime) {
        this.locks = locks;
        this.call = call;
        this.nanoTime = nanoTime;
    }

    /** Enables the paused fallback; {@code null} disables it (a lost conflict then leaves the rows inlined). */
    public void setPausedFlush(PausedFlush pausedFlush) {
        this.pausedFlush = pausedFlush;
    }

    PausedFlush pausedFlush() {
        return pausedFlush;
    }

    /**
     * Flushes each of {@code lakeTables} (bare names such as {@code entity_order}, {@code general_my_topic}) on
     * {@code conn}. A table is skipped while its lock is held by another operation; a table whose flush fails is
     * logged at WARN, rolled back and skipped.
     */
    public FlushResult flush(Connection conn, Collection<String> lakeTables) {
        long rows = 0;
        List<String> skipped = new ArrayList<>();
        List<String> failed = new ArrayList<>();
        int retries = 0;
        int pausedCount = 0;
        boolean interrupted = false;
        for (String table : lakeTables) {
            String lockTarget = CompactionLockManager.targetForLakeTable(table).orElse(null);
            try {
                if (lockTarget != null && !locks.tryAcquireExclusive(lockTarget)) {
                    log.info("Compaction lock '{}' held by another operation, not flushing {} now", lockTarget, table);
                    skipped.add(table);
                    continue;
                }
            } catch (SQLException e) {
                log.warn("Could not acquire compaction lock '{}' ({}); not flushing {} now", lockTarget,
                        e.getMessage(), table);
                failed.add(table);
                continue;
            }
            try {
                PausedFlush paused = pausedFlush;
                if (paused != null && pauseFirst.contains(table)) {
                    long r = flushPaused(conn, paused, table, failed);
                    if (r >= 0) { rows += r; pausedCount++; }
                } else {
                    Attempts a = flushUnpaused(conn, table, failed);
                    rows += a.rows;
                    retries += a.retries;
                    interrupted = a.interrupted;
                    if (a.lostConflict) {
                        if (paused != null) {
                            long r = flushPaused(conn, paused, table, failed);
                            if (r >= 0) { rows += r; pausedCount++; }
                        } else {
                            log.warn("Flushing inlined rows of {} lost a commit conflict; they stay inlined until the "
                                    + "next flush", table);
                            failed.add(table);
                        }
                    }
                }
                if (Thread.currentThread().isInterrupted()) interrupted = true;
            } finally {
                if (lockTarget != null) locks.releaseExclusive(lockTarget);
            }
            if (interrupted) break;
        }
        return new FlushResult(rows, List.copyOf(skipped), List.copyOf(failed), retries, pausedCount);
    }

    /** Outcome of the unpaused attempts on one table; {@code lostConflict}: gave up on a commit conflict. */
    private record Attempts(long rows, int retries, boolean lostConflict, boolean interrupted) {}

    /** Unpaused attempts with the bounded conflict retry; a non-conflict failure is added to {@code failed}. */
    private Attempts flushUnpaused(Connection conn, String table, List<String> failed) {
        long backoff = FIRST_BACKOFF_MS;
        long tableStart = nanoTime.getAsLong();
        int retries = 0;
        for (int attempt = 1; ; attempt++) {
            long attemptStart = nanoTime.getAsLong();
            try {
                return new Attempts(call.flush(conn, table), retries, false, false);
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(conn, "ducklake_flush_inlined_data for " + table);
                if (!DuckDbErrors.isCommitConflict(e)) {
                    log.warn("Flushing inlined rows of {} failed ({}); they stay inlined until the next flush",
                            table, e.getMessage());
                    failed.add(table);
                    return new Attempts(0, retries, false, false);
                }
                if (attempt >= MAX_ATTEMPTS) {
                    log.info("Flushing inlined rows of {} lost a commit conflict {} times", table, MAX_ATTEMPTS);
                    return new Attempts(0, retries, true, false);
                }
                long now = nanoTime.getAsLong();
                long attemptMs = (now - attemptStart) / 1_000_000;
                long totalMs = (now - tableStart) / 1_000_000;
                if (attemptMs >= RETRY_IF_ATTEMPT_UNDER_MS || totalMs + backoff > MAX_RETRY_TIME_MS) {
                    log.info("Flushing inlined rows of {} lost a commit conflict after {} ms (attempt {})",
                            table, attemptMs, attempt);
                    return new Attempts(0, retries, true, false);
                }
                log.debug("Flush of {} lost a commit conflict (attempt {}/{}), retrying in {} ms", table,
                        attempt, MAX_ATTEMPTS, backoff);
                retries++;
                // No monitor is held here; the table's lock stays held across the retries.
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted while retrying the flush of {}; rows stay inlined", table);
                    failed.add(table);
                    return new Attempts(0, retries, false, true);
                }
                backoff *= 2;
            }
        }
    }

    /**
     * One paused flush of {@code table}; remembers whether the next one should pause straight away. Returns the rows
     * flushed, or -1 when it didn't run or failed (logged and added to {@code failed}; an interrupt is restored on the
     * thread, and the caller stops).
     */
    private long flushPaused(Connection conn, PausedFlush paused, String table, List<String> failed) {
        // read on the caller's connection before the task is queued, never inside the pause
        String pending = pendingDeletesNote(conn, table);
        long start = nanoTime.getAsLong();
        try {
            long rows = paused.flush(table);
            long ms = (nanoTime.getAsLong() - start) / 1_000_000;
            if (ms >= RETRY_IF_ATTEMPT_UNDER_MS) {
                if (pauseFirst.add(table)) {
                    log.info("Flushed {} inlined rows of {} with recording paused for {} ms{}; its next flushes pause "
                            + "straight away", rows, table, ms, pending);
                } else {
                    log.info("Flushed {} inlined rows of {} with recording paused for {} ms{}", rows, table, ms, pending);
                }
            } else {
                pauseFirst.remove(table);
                log.debug("Flushed {} inlined rows of {} with recording paused for {} ms{}", rows, table, ms, pending);
            }
            return rows;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted before the paused flush of {} started; rows stay inlined", table);
            failed.add(table);
            return -1;
        } catch (SQLException e) {
            log.warn("The paused flush of {} failed ({}); its rows stay inlined until the next flush", table,
                    e.getMessage());
            failed.add(table);
            return -1;
        }
    }

    /**
     * {@code " (N data files had pending deletes)"} for a flush log line, or {@code ""} when the catalog can't say. A
     * flush writes one delete file per such data file, one at a time (duckdb/ducklake#2038): the slow part on object
     * storage.
     */
    public static String pendingDeletesNote(Connection conn, String table) {
        long files = CassetteCatalogStats.pendingDeleteFiles(conn, table);
        return files < 0 ? "" : " (" + files + " data files had pending deletes)";
    }

    /**
     * A {@link PausedFlush} on {@code channel}: the flush runs as a maintenance task on the drain's connection. It
     * waits up to {@link #PAUSED_START_WAIT_MS} for the task to start (then withdraws it), and once started, until it
     * ends: the caller keeps the table's lock that long. An interrupt while it runs is restored after it ends.
     */
    public static PausedFlush viaWriteChannel(DuckLakeWriteChannel channel) {
        return table -> {
            DuckLakeWriteChannel.MaintenanceTask<Long> task;
            try {
                task = channel.submitMaintenance("flush inlined rows of " + table, c -> flushTable(c, table));
            } catch (RejectedExecutionException | IllegalStateException e) {
                throw new SQLException("the paused flush of " + table + " could not be queued: " + e.getMessage(), e);
            }
            return awaitPaused(task, table, PAUSED_START_WAIT_MS);
        };
    }

    static long awaitPaused(DuckLakeWriteChannel.MaintenanceTask<Long> task, String table, long startWaitMs)
            throws SQLException, InterruptedException {
        boolean interrupted = false;
        try {
            try {
                return unwrap(() -> task.result().get(startWaitMs, TimeUnit.MILLISECONDS), table);
            } catch (TimeoutException e) {
                if (task.cancelIfNotStarted()) {
                    throw new SQLException("the paused flush of " + table + " did not start within "
                            + startWaitMs + " ms");
                }
            } catch (InterruptedException e) {
                if (task.cancelIfNotStarted()) throw e;
                interrupted = true;
            }
            // Started: it ends on its own (the maintenance connection's http_timeout bounds a wedged upload).
            while (true) {
                try {
                    return unwrap(() -> task.result().get(), table);
                } catch (InterruptedException e) {
                    interrupted = true;
                } catch (TimeoutException e) {
                    throw new IllegalStateException(e);   // untimed get
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @FunctionalInterface
    private interface Wait {
        Long get() throws ExecutionException, InterruptedException, TimeoutException;
    }

    private static long unwrap(Wait wait, String table)
            throws SQLException, InterruptedException, TimeoutException {
        try {
            return wait.get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof SQLException sql) throw sql;
            throw new SQLException("the paused flush of " + table + " failed: " + e.getCause(), e.getCause());
        } catch (java.util.concurrent.CancellationException e) {
            throw new SQLException("the paused flush of " + table + " was withdrawn", e);
        }
    }

    private static long flushTable(Connection conn, String table) throws SQLException {
        synchronized (conn) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("CALL ducklake_flush_inlined_data('lake', table_name => '"
                         + table.replace("'", "''") + "')")) {
                long rows = 0;
                while (rs.next()) rows += rs.getLong("rows_flushed");
                log.debug("Flushed {} inlined rows of {} to Parquet", rows, table);
                return rows;
            }
        }
    }

    /** The table names of {@code lake.main}. */
    public static List<String> lakeMainTables(Connection conn) throws SQLException {
        synchronized (conn) {
            List<String> out = new ArrayList<>();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT table_name FROM duckdb_tables() "
                         + "WHERE database_name = 'lake' AND schema_name = 'main' ORDER BY table_name")) {
                while (rs.next()) out.add(rs.getString(1));
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(conn, "lakeMainTables");
                throw e;
            }
            return out;
        }
    }
}
