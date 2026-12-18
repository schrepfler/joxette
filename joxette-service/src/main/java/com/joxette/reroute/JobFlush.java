package com.joxette.reroute;

import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.reroute.ChunkDiff.ChunkChanges;
import com.joxette.reroute.ChunkDiff.EntityInsert;
import com.joxette.reroute.ChunkDiff.EntityUpdate;
import com.joxette.reroute.RerouteTimings.Phase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Review S7: flushes the inlined rows a job wrote to its own tables, as write-channel maintenance tasks on the drain's
 * connection. Chunk inserts stay below the inlining limit, so the rewritten rows pile up inlined; a flush from another
 * connection loses DuckLake commit conflicts against a live recorder, one on the drain can't (the appends go through
 * the same drain).
 *
 * <p>A table is due once the job wrote {@code flush-rows} rows to it since its last flush, or at a segment's end when it
 * wrote any. Each due table's flush is its own pause: it waits {@code pause-min-gap} after the previous pause
 * ({@link RerouteJobRun#awaitGap()}), takes the job's locks (all or none, for up to {@code lock-wait}), runs one
 * maintenance task, releases the locks and counts as a pause for the next gap. Busy locks, a task that can't be queued
 * or doesn't start, or one still running end the round: the remaining tables wait for a later flush. It never fails the job: a lock wait that runs out, a full maintenance
 * queue or a failed flush log a WARN and keep the table's count, so the rows stay inlined (and readable) until a later
 * flush. A task still running after {@code apply-end-wait} keeps the locks until it ends.
 */
final class JobFlush {

    private static final Logger log = LoggerFactory.getLogger(JobFlush.class);
    /** A flush at least this long (queue wait included) is logged at INFO, as {@code InlinedFlusher} does. */
    private static final long SLOW_FLUSH_MS = 2_000;

    private final RerouteJobRun job;
    private final RerouteServices s;
    /** Entity type → its table, for the types the job's locks cover. */
    private final Map<String, String> entityTables = new HashMap<>();
    /** The general table when the job's locks cover it, else null. */
    private final String generalTable;
    /** Rows written per table since its last flush, in lock order. */
    private final Map<String, Long> since = new LinkedHashMap<>();
    /** Back-off after a failed flush: the table's {@code since} count it must reach before a mid-segment retry. */
    private final Map<String, Long> retryAt = new HashMap<>();

    /**
     * @param routedTypes  the entity types the job writes (and locks)
     * @param generalTable the general table when the job locks it, else null
     */
    JobFlush(RerouteJobRun job, Collection<String> routedTypes, String generalTable) {
        this.job = job;
        this.s = job.s;
        for (String type : routedTypes) {
            String table = ChunkApply.entityTable(type);
            entityTables.put(type, table);
            since.put(table, 0L);
        }
        this.generalTable = generalTable;
        if (generalTable != null) since.put(generalTable, 0L);
    }

    /**
     * Rows an applied chunk wrote, per table: entity inserts and in-place updates (an update rewrites the row) by type,
     * and the general copies updated. Deletes add no rows. Types outside the job's locks are not tracked.
     */
    void rowsWritten(ChunkChanges changes) {
        for (EntityInsert i : changes.inserts()) add(entityTables.get(i.type()), 1);
        for (EntityUpdate u : changes.updates()) add(entityTables.get(u.type()), 1);
        add(generalTable, changes.counts().generalRowsUpdated());
    }

    private void add(String table, long rows) {
        if (table != null && rows > 0) since.merge(table, rows, Long::sum);
    }

    /** Flushes the due tables, if any; {@code segmentEnd}: every table written since its last flush is due. */
    void flushIfDue(boolean segmentEnd) throws InterruptedException {
        long threshold = Math.max(1, s.settings().getFlushRows());
        List<String> due = new ArrayList<>();
        since.forEach((table, rows) -> {
            if (rows > 0 && (segmentEnd || rows >= Math.max(threshold, retryAt.getOrDefault(table, 0L)))) due.add(table);
        });
        if (due.isEmpty()) return;

        for (String table : due) {
            if (!flushRound(table)) break;
        }
    }

    /**
     * One table's flush as its own pause: the gap, the locks, the task, the locks released. False when the rest of the
     * round should wait for a later flush (locks busy, the queue stuck, or the task still running).
     */
    private boolean flushRound(String table) throws InterruptedException {
        long t0 = System.nanoTime();
        job.awaitGap();
        long mark = job.timings.since(Phase.GAP, t0);
        if (!acquireLocks(table)) {
            job.timings.since(Phase.FLUSH, mark);
            return false;
        }
        Flushed result = null;
        try {
            result = flush(table);
        } finally {
            job.applyEnded();
            if (result instanceof Flushed.StillRunning running) {
                job.locks.releaseWhen(running.ended(), "a job flush");
            } else {
                job.locks.releaseAll();
            }
            job.timings.since(Phase.FLUSH, mark);
        }
        if (Thread.interrupted()) throw new InterruptedException("interrupted during a job flush");
        return result instanceof Flushed.Over;
    }

    /** How one table's flush task ended, as far as the job waited. */
    private sealed interface Flushed {
        /** Flushed, or failed: the round goes on. */
        record Over() implements Flushed {}

        /** Never ran (queue full or stuck, channel stopped): the round stops. */
        record NotRun() implements Flushed {}

        /** Still running after {@code apply-end-wait}: the locks follow {@code ended}, the round stops. */
        record StillRunning(CompletableFuture<?> ended) implements Flushed {}
    }

    /** All of the job's locks for up to {@code lock-wait}; false (WARN) when they stay busy or can't be read. */
    private boolean acquireLocks(String table) throws InterruptedException {
        Duration lockWait = s.settings().getLockWait();
        long deadline = System.nanoTime() + lockWait.toNanos();
        try {
            while (!job.locks.tryAcquireAll()) {
                if (System.nanoTime() - deadline >= 0) {
                    log.warn("Re-route job {}: the locks {} stayed busy for {}; not flushing {} now, their rows stay "
                            + "inlined until a later flush", job.jobId, job.locks.targets(), lockWait, table);
                    return false;
                }
                Thread.sleep(job.poll());
            }
            return true;
        } catch (SQLException e) {
            log.warn("Re-route job {}: could not take the locks {} ({}); not flushing {} now", job.jobId,
                    job.locks.targets(), e.getMessage(), table);
            return false;
        }
    }

    /**
     * One table's flush task, awaited up to {@code apply-end-wait}. Its pause ({@code pause{phase=flush}}) is recorded
     * when it ends: here, or for a task still running, when it completes.
     */
    private Flushed flush(String table) throws InterruptedException {
        Duration endWait = s.settings().getApplyEndWait();
        // on the job's own connection, before the task is queued (never inside the pause)
        String pending = com.joxette.compaction.InlinedFlusher.pendingDeletesNote(job.conn, table);
        long a0 = System.nanoTime();
        DuckLakeWriteChannel.MaintenanceTask<Long> task;
        try {
            task = s.channel().submitMaintenance("re-route " + job.topic() + " flush " + table,
                    conn -> flushOn(conn, table));
        } catch (RejectedExecutionException | IllegalStateException e) {
            log.warn("Re-route job {}: the flush of {} could not be queued ({}); its rows stay inlined until a later "
                    + "flush", job.jobId, table, e.getMessage());
            return new Flushed.NotRun();
        }
        try {
            long rows = task.result().get(endWait.toNanos(), TimeUnit.NANOSECONDS);
            since.put(table, 0L);
            retryAt.remove(table);
            long ms = Duration.ofNanos(System.nanoTime() - a0).toMillis();
            // ms runs from before queueing: the queue wait is in it, so it is no pure recording-pause time
            String line = "Re-route job {}: flushed {} inlined rows of {} in {} ms, queue wait included{}";
            if (ms >= SLOW_FLUSH_MS) {
                log.info(line, job.jobId, rows, table, ms, pending);
            } else {
                log.debug(line, job.jobId, rows, table, ms, pending);
            }
            recordPause(a0);
            return new Flushed.Over();
        } catch (TimeoutException e) {
            if (task.cancelIfNotStarted()) {
                log.warn("Re-route job {}: the flush of {} did not start within {}; its rows stay inlined until a "
                        + "later flush", job.jobId, table, endWait);
                return new Flushed.NotRun();
            }
            log.warn("Re-route job {}: the flush of {} is still running after {}; the locks are released when it ends",
                    job.jobId, table, endWait);
            return stillRunning(task, a0);
        } catch (ExecutionException e) {
            log.warn("Re-route job {}: the flush of {} failed ({}); its rows stay inlined until a later flush",
                    job.jobId, table, String.valueOf(e.getCause()));
            // Back off: no mid-segment retry until the table has gained another flush-rows rows (segment end still retries)
            retryAt.put(table, since.getOrDefault(table, 0L) + Math.max(1, s.settings().getFlushRows()));
            recordPause(a0);
            return new Flushed.Over();
        } catch (InterruptedException e) {
            if (task.cancelIfNotStarted()) throw e;
            // Running: keep the locks until it ends, then stop the job (flushRound rethrows the interrupt)
            Thread.currentThread().interrupt();
            return stillRunning(task, a0);
        }
    }

    private Flushed stillRunning(DuckLakeWriteChannel.MaintenanceTask<Long> task, long a0) {
        task.result().whenComplete((r, e) -> recordPause(a0));
        return new Flushed.StillRunning(task.result());
    }

    private void recordPause(long a0) {
        s.metrics().flushPause(job.topic(), Duration.ofNanos(System.nanoTime() - a0));
    }

    /** On the drain's connection; the table name is one of the job's validated table names. */
    private static long flushOn(Connection conn, String table) throws SQLException {
        synchronized (conn) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("CALL ducklake_flush_inlined_data('lake', table_name => '"
                         + table.replace("'", "''") + "')")) {
                long rows = 0;
                while (rs.next()) rows += rs.getLong("rows_flushed");
                return rows;
            }
        }
    }
}
