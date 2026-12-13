package com.joxette.compaction;

import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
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
 * <p>Statements run inside {@code synchronized(conn)}; the lock handling does not.
 */
public class InlinedFlusher {

    private static final Logger log = LoggerFactory.getLogger(InlinedFlusher.class);

    /** Outcome of one {@link #flush} call. */
    public record FlushResult(long rowsFlushed, List<String> skippedLocked, List<String> failed,
                              int conflictRetries) {}

    /** One flush statement for one table; the seam lets a test inject commit conflicts. */
    @FunctionalInterface
    interface FlushCall {
        long flush(Connection conn, String table) throws SQLException;
    }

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
                long backoff = FIRST_BACKOFF_MS;
                long tableStart = nanoTime.getAsLong();
                for (int attempt = 1; ; attempt++) {
                    long attemptStart = nanoTime.getAsLong();
                    try {
                        rows += call.flush(conn, table);
                        break;
                    } catch (SQLException e) {
                        DuckDbSession.rollbackQuietly(conn, "ducklake_flush_inlined_data for " + table);
                        if (!DuckDbErrors.isCommitConflict(e)) {
                            log.warn("Flushing inlined rows of {} failed ({}); they stay inlined until the next flush",
                                    table, e.getMessage());
                            failed.add(table);
                            break;
                        }
                        if (attempt >= MAX_ATTEMPTS) {
                            log.warn("Flushing inlined rows of {} lost a commit conflict {} times; they stay inlined "
                                    + "until the next flush", table, MAX_ATTEMPTS);
                            failed.add(table);
                            break;
                        }
                        long now = nanoTime.getAsLong();
                        long attemptMs = (now - attemptStart) / 1_000_000;
                        long totalMs = (now - tableStart) / 1_000_000;
                        if (attemptMs >= RETRY_IF_ATTEMPT_UNDER_MS || totalMs + backoff > MAX_RETRY_TIME_MS) {
                            log.warn("Flushing inlined rows of {} lost a commit conflict after {} ms (attempt {}); "
                                    + "not retrying, they stay inlined", table, attemptMs, attempt);
                            failed.add(table);
                            break;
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
                            interrupted = true;
                            break;
                        }
                        backoff *= 2;
                    }
                }
            } finally {
                if (lockTarget != null) locks.releaseExclusive(lockTarget);
            }
            if (interrupted) break;
        }
        return new FlushResult(rows, List.copyOf(skipped), List.copyOf(failed), retries);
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
