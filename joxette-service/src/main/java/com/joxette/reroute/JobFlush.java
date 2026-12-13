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
 * wrote any. A due flush waits {@code pause-min-gap} after the previous pause ({@link RerouteJobRun#awaitGap()}), takes
 * the job's locks (all or none, for up to {@code lock-wait}), runs one maintenance task per due table, releases the
 * locks and counts as a pause for the next gap. It never fails the job: a lock wait that runs out, a full maintenance
 * queue or a failed flush log a WARN and keep the table's count, so the rows stay inlined (and readable) until a later
 * flush. A task still running after {@code apply-end-wait} keeps the locks until it ends.
 */
final class JobFlush {

    private static final Logger log = LoggerFactory.getLogger(JobFlush.class);

    private final RerouteJobRun job;
    private final RerouteServices s;
    /** Entity type → its table, for the types the job's locks cover. */
    private final Map<String, String> entityTables = new HashMap<>();
    /** The general table when the job's locks cover it, else null. */
    private final String generalTable;
    /** Rows written per table since its last flush, in lock order. */
    private final Map<String, Long> since = new LinkedHashMap<>();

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
            if (rows > 0 && (segmentEnd || rows >= threshold)) due.add(table);
        });
        if (due.isEmpty()) return;

        long t0 = System.nanoTime();
        job.awaitGap();
        long mark = job.timings.since(Phase.GAP, t0);
        if (!acquireLocks(due)) {
            job.timings.since(Phase.FLUSH, mark);
            return;
        }
        CompletableFuture<?> stillRunning = null;
        try {
            for (String table : due) {
                stillRunning = flush(table);
                if (stillRunning != null) break;
            }
        } finally {
            job.applyEnded();
            if (stillRunning == null) {
                job.locks.releaseAll();
            } else {
                job.locks.releaseWhen(stillRunning, "a job flush");
            }
            job.timings.since(Phase.FLUSH, mark);
        }
        if (Thread.interrupted()) throw new InterruptedException("interrupted during a job flush");
    }

    /** All of the job's locks for up to {@code lock-wait}; false (WARN) when they stay busy or can't be read. */
    private boolean acquireLocks(List<String> due) throws InterruptedException {
        Duration lockWait = s.settings().getLockWait();
        long deadline = System.nanoTime() + lockWait.toNanos();
        try {
            while (!job.locks.tryAcquireAll()) {
                if (System.nanoTime() - deadline >= 0) {
                    log.warn("Re-route job {}: the locks {} stayed busy for {}; not flushing {} now, their rows stay "
                            + "inlined until a later flush", job.jobId, job.locks.targets(), lockWait, due);
                    return false;
                }
                Thread.sleep(job.poll());
            }
            return true;
        } catch (SQLException e) {
            log.warn("Re-route job {}: could not take the locks {} ({}); not flushing {} now", job.jobId,
                    job.locks.targets(), e.getMessage(), due);
            return false;
        }
    }

    /**
     * One table's flush task. Returns null when it is over (flushed, failed or never started); the task's completion
     * when it is still running after {@code apply-end-wait} (the caller keeps the locks until it ends).
     */
    private CompletableFuture<?> flush(String table) throws InterruptedException {
        Duration endWait = s.settings().getApplyEndWait();
        long a0 = System.nanoTime();
        DuckLakeWriteChannel.MaintenanceTask<Long> task;
        try {
            task = s.channel().submitMaintenance("re-route " + job.topic() + " flush " + table,
                    conn -> flushOn(conn, table));
        } catch (RejectedExecutionException | IllegalStateException e) {
            log.warn("Re-route job {}: the flush of {} could not be queued ({}); its rows stay inlined until a later "
                    + "flush", job.jobId, table, e.getMessage());
            return null;
        }
        try {
            long rows = task.result().get(endWait.toNanos(), TimeUnit.NANOSECONDS);
            since.put(table, 0L);
            log.debug("Re-route job {}: flushed {} inlined rows of {}", job.jobId, rows, table);
            s.metrics().flushPause(job.topic(), Duration.ofNanos(System.nanoTime() - a0));
            return null;
        } catch (TimeoutException e) {
            if (task.cancelIfNotStarted()) {
                log.warn("Re-route job {}: the flush of {} did not start within {}; its rows stay inlined until a "
                        + "later flush", job.jobId, table, endWait);
                return null;
            }
            log.warn("Re-route job {}: the flush of {} is still running after {}; the locks are released when it ends",
                    job.jobId, table, endWait);
            return task.result();
        } catch (ExecutionException e) {
            log.warn("Re-route job {}: the flush of {} failed ({}); its rows stay inlined until a later flush",
                    job.jobId, table, String.valueOf(e.getCause()));
            s.metrics().flushPause(job.topic(), Duration.ofNanos(System.nanoTime() - a0));
            return null;
        } catch (InterruptedException e) {
            if (task.cancelIfNotStarted()) throw e;
            // Running: keep the locks until it ends (the caller sees a non-null result), then stop the job
            Thread.currentThread().interrupt();
            return task.result();
        }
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
