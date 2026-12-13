package com.joxette.reroute;

import com.joxette.replay.MessageRouter;
import com.joxette.reroute.ChunkApply.ApplyOutcome;
import com.joxette.reroute.KnownEntityDeltas.DeltaResult;
import com.joxette.reroute.RerouteJobRun.Stop;
import com.joxette.reroute.RerouteTimings.Phase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;

/**
 * The chunk loop of one segment (spec 11.5, delta 5.3): per chunk wait the gap, honour a cancel, end
 * {@code SUPERSEDED} once the pinned rules are no longer current, wait for a healthy write sink, read the chunk and
 * compute D, take the locks, apply, release the locks once the outcome is known, write the {@code known_entities}
 * deltas and the progress, then flush the job's tables when one is due ({@link JobFlush}). Outcomes:
 *
 * <ul>
 *   <li>{@code Changed}: re-plan the rest of the segment;</li>
 *   <li>{@code TooSlow}: halve the chunk; a single message still too slow fails the job ({@code chunk-too-slow});</li>
 *   <li>{@code Conflict}: retry with backoff (from {@code conflict-backoff}, doubling) 5 times, then halve; after
 *       {@code max-chunk-attempts} conflicts on one chunk the job is {@code INTERRUPTED};</li>
 *   <li>enqueue failure (maintenance queue full): after {@code max-enqueue-failures} in a row, {@code INTERRUPTED};</li>
 *   <li>{@code Unfinished}: the locks are released when the apply ends; the job is {@code INTERRUPTED}, with
 *       {@code knownEntitiesStale} unless the apply already ended without committing (if it commits later, its deltas
 *       are never written).</li>
 * </ul>
 */
final class ChunkStep {

    private static final Logger log = LoggerFactory.getLogger(ChunkStep.class);
    static final int CONFLICT_RETRIES = 5;

    /** The message of the last {@code Conflict} outcome, logged by {@link #onConflict}. */
    private String conflictMessage;

    private enum Result { APPLIED, REPLAN, TOO_SLOW, CONFLICT, ENQUEUE_FAILED }

    private final RerouteJobRun job;
    private final RerouteServices s;
    private int size;
    // Per chunk start index
    private int conflicts;
    private int conflictStreak;
    private int enqueueFailures;
    // Of the last apply
    private long snapshotAfter;
    private Duration applyTook = Duration.ZERO;
    /** Fastest writing apply so far: the fixed per-apply cost the sizer subtracts. */
    private Duration applyFloor = Duration.ZERO;
    /** Whether the last APPLIED outcome wrote rows; empty and no-op chunks skip the write statements and say nothing about the fixed cost. */
    private boolean lastApplyWrote;

    ChunkStep(RerouteJobRun job) {
        this.job = job;
        this.s = job.s;
        this.size = ChunkSizer.initial(s.settings().getChunkMessages());
    }

    void runSegment(Segment segment) throws Exception {
        Segment rest = segment;
        while (rest != null) rest = planAndApply(rest);
    }

    /** Plans {@code segment} and applies its chunks; returns what is left to re-plan, or null when done. */
    private Segment planAndApply(Segment segment) throws Exception {
        Instant planned = Instant.now();
        long p0 = System.nanoTime();
        try (ReroutePlanner.PlanHandle plan = job.planner.plan(segment, job.routed, job.base.sourceTypes())) {
            job.timings.since(Phase.PLAN, p0);
            ChunkSource source = new ChunkSource(plan);
            long planSnapshot = plan.planSnapshot();
            long idx = 0;
            boolean emptyDone = false;
            while (plan.positionCount() == 0 ? !emptyDone : idx < plan.positionCount()) {
                ReroutePlanner.Chunk chunk = plan.positionCount() == 0 ? plan.chunks(1).next()
                        : plan.chunk(idx, Math.max(1, Math.min(size, s.settings().getChunkMessages())));
                switch (runChunk(source, chunk, planSnapshot, planned)) {
                    case APPLIED -> {
                        conflicts = 0;
                        conflictStreak = 0;
                        enqueueFailures = 0;
                        emptyDone = true;
                        idx = chunk.endIdx();
                        if (lastApplyWrote) applyFloor = ChunkSizer.floor(applyFloor, applyTook);
                        size = ChunkSizer.next(Math.max(1, chunk.size()), applyTook, applyFloor, s.settings().getPauseMax(),
                                s.settings().getChunkMessages());
                        if (snapshotAfter < 0) return restAfter(segment, chunk, plan);   // can't advance: re-plan
                        planSnapshot = snapshotAfter;
                    }
                    case REPLAN -> {
                        job.addCounts(RerouteCounts.ofLoop(0, 1, 0, 0, 0));
                        return chunk.first() == null ? segment : from(segment, chunk.first());
                    }
                    case TOO_SLOW -> {
                        if (chunk.size() <= 1) {
                            throw new RerouteFailure("chunk-too-slow", "a single message could not be applied within "
                                    + s.settings().getPauseMax(), null);
                        }
                        size = ChunkSizer.halve(chunk.size());
                        log.warn("Re-route job {}: a chunk of {} messages did not fit pause-max {}; halved to {}",
                                job.jobId, chunk.size(), s.settings().getPauseMax(), size);
                    }
                    case CONFLICT -> onConflict(chunk, conflictMessage);
                    case ENQUEUE_FAILED -> {
                        if (++enqueueFailures >= s.settings().getMaxEnqueueFailures()) {
                            throw new Stop(RerouteStatus.INTERRUPTED, "enqueue-failures", enqueueFailures
                                    + " consecutive chunk applies could not be queued on the write channel");
                        }
                    }
                }
            }
            return null;
        }
    }

    private void onConflict(ReroutePlanner.Chunk chunk, String message) throws InterruptedException {
        log.info("Re-route job {}: chunk apply lost a commit conflict (attempt {}): {}", job.jobId, conflicts + 1, message);
        job.addCounts(RerouteCounts.ofLoop(1, 0, 0, 0, 0));
        s.metrics().conflict(job.topic());
        if (++conflicts >= s.settings().getMaxChunkAttempts()) {
            throw new Stop(RerouteStatus.INTERRUPTED, "max-chunk-attempts", conflicts
                    + " applies of one chunk lost a commit conflict");
        }
        if (++conflictStreak <= CONFLICT_RETRIES) {
            Thread.sleep(s.settings().getConflictBackoff().multipliedBy(1L << (conflictStreak - 1)));
        } else {
            size = ChunkSizer.halve(chunk.size());
            conflictStreak = 0;
        }
    }

    /** The segment from {@code p} on (at or after it in position order). */
    private static Segment from(Segment seg, Position p) {
        return new Segment(seg.topic(), seg.entityOnly(), seg.from(), seg.to(), p, seg.upper(), seg.rows());
    }

    /** The segment after {@code chunk}, or null when it was the last. */
    private static Segment restAfter(Segment seg, ReroutePlanner.Chunk chunk, ReroutePlanner.PlanHandle plan) {
        if (chunk.last() == null || chunk.endIdx() >= plan.positionCount()) return null;
        Position last = chunk.last();
        return from(seg, new Position(last.partition(), last.offset() + 1, last.kafkaTimestamp()));
    }

    // ------------------------------------------------------------------------------------------------------------

    private Result runChunk(ChunkSource source, ReroutePlanner.Chunk chunk, long planSnapshot, Instant planned)
            throws Exception {
        long t0 = System.nanoTime();
        job.awaitGap();
        long mark = job.timings.since(Phase.GAP, t0);
        job.checkCancel();
        MessageRouter.RoutingSnapshot snapshot = s.router().snapshot();
        if (!job.pinned.matches(snapshot.pinnable(job.topic()))
                || !job.pinned.stillCurrent(s.router(), s.config(), s.index())) {
            throw new Stop(RerouteStatus.SUPERSEDED, RerouteJobRun.SUPERSEDED_REASON,
                    "the topic's rules changed since the job pinned them");
        }
        awaitSink();
        mark = job.timings.since(Phase.CHECKS, mark);
        ChunkSource.ChunkData data = source.load(chunk);
        mark = job.timings.since(Phase.READ, mark);
        DesiredRows.Desired desired = DesiredRows.compute(snapshot, job.topic(), data.sources(), data.stored(),
                job.scope);
        mark = job.timings.since(Phase.DESIRED, mark);
        ChunkApply.Input input = new ChunkApply.Input(job.topic(), desired, data.stored(), data.sources(),
                snapshot.plan(job.topic()), s.router().indexEnabled(), planSnapshot, job.scope);
        acquireLocks();
        mark = job.timings.since(Phase.LOCKS, mark);

        ApplyOutcome outcome = apply(input, chunk);
        job.timings.since(Phase.APPLY, mark);
        if (outcome == null) return Result.ENQUEUE_FAILED;
        return switch (outcome) {
            case ApplyOutcome.Applied a -> {
                lastApplyWrote = !a.changes().isEmpty();
                applied(a, data.sources().size(), chunk, planned, t0);
                job.flush.flushIfDue(false);
                yield Result.APPLIED;
            }
            case ApplyOutcome.Changed c -> Result.REPLAN;
            case ApplyOutcome.TooSlow t -> Result.TOO_SLOW;
            case ApplyOutcome.Conflict c -> {
                conflictMessage = c.message();
                yield Result.CONFLICT;
            }
            case ApplyOutcome.Unfinished u -> throw new IllegalStateException("handled in apply");
        };
    }

    /**
     * The apply under the locks; null for an enqueue failure. The locks are released once the outcome is known, on
     * every path but {@code Unfinished}, which releases them when the apply ends.
     */
    private ApplyOutcome apply(ChunkApply.Input input, ReroutePlanner.Chunk chunk) throws Exception {
        long a0 = System.nanoTime();
        boolean releaseNow = true;
        try {
            ApplyOutcome outcome;
            try {
                outcome = s.apply().apply(input, chunk, s.settings().getPauseMax());
            } catch (RejectedExecutionException e) {
                job.addCounts(RerouteCounts.ofLoop(0, 0, 0, 1, 0));
                return null;
            }
            applyTook = Duration.ofNanos(System.nanoTime() - a0);
            s.metrics().pause(job.topic(), applyTook);
            job.addCounts(RerouteCounts.ofLoop(0, 0, 1, 0, applyTook.toMillis()));
            if (outcome instanceof ApplyOutcome.Unfinished u) {
                releaseNow = false;
                job.locks.releaseWhen(u.ended());
                // It may still commit after the job ended: its known_entities deltas would never be written (a resume
                // re-plans the chunk to no change). Unless it already ended without committing, the counts are stale.
                if (mayStillCommit(u)) {
                    job.markStale("a chunk apply outlived its watchdog; if it commits, its known_entities deltas are "
                            + "not written");
                }
                if (Thread.interrupted()) throw new InterruptedException("interrupted during a chunk apply");
                throw new Stop(RerouteStatus.INTERRUPTED, "apply-unfinished", "a chunk apply was still running "
                        + s.settings().getApplyEndWait() + " after it was cancelled; its locks are released when it ends");
            }
            return outcome;
        } finally {
            job.applyEnded();
            if (releaseNow) job.locks.releaseAll();
        }
    }

    /** False only when the apply already ended with an outcome other than {@code Applied}. */
    private static boolean mayStillCommit(ApplyOutcome.Unfinished u) {
        java.util.concurrent.CompletableFuture<ApplyOutcome> ended = u.ended();
        if (!ended.isDone()) return true;
        if (ended.isCompletedExceptionally()) return false;   // failed or cancelled: rolled back
        return ended.join() instanceof ApplyOutcome.Applied;
    }

    private void applied(ApplyOutcome.Applied a, int messagesRead, ReroutePlanner.Chunk chunk, Instant planned, long t0)
            throws SQLException {
        snapshotAfter = a.snapshotAfter();
        long t = System.nanoTime();
        // Review S8: a whole-topic job ends with the rebuild of these types, which replaces their deltas. The job is
        // marked approximate here for every chunk with entity changes (not decided by the rebuild's result).
        ChunkDiff.ChunkChanges forDeltas = a.changes();
        Set<String> rebuilt = job.rebuildTypes();
        if (!rebuilt.isEmpty()) {
            forDeltas = forDeltas.withoutTypes(rebuilt);
            if (a.changes().hasEntityChanges()) job.approximate = true;
        }
        DeltaResult d = s.deltas().apply(job.topic(), forDeltas, planned, job.conn);
        t = job.timings.since(Phase.DELTAS, t);
        job.approximate |= d.approximate();
        if (d.stale()) job.markStale("a known_entities delta could not be written");
        job.flush.rowsWritten(a.changes());   // all rows written, whatever the deltas left out
        ChunkDiff.Counts n = a.changes().counts();
        job.addCounts(RerouteCounts.ofChunk(n, messagesRead));
        s.metrics().chunk(job.topic(), n, Duration.ofNanos(System.nanoTime() - t0));
        job.chunkDone(chunk.size(), chunk.first(), chunk.last());
        job.timings.since(Phase.PROGRESS, t);
    }

    // ------------------------------------------------------------------------------------------------------------
    // Waiting: WAITING_SINK, WAITING_LOCK
    // ------------------------------------------------------------------------------------------------------------

    private void awaitSink() throws Exception {
        if (s.channel().isHealthy()) return;
        job.setStatus(RerouteStatus.WAITING_SINK);
        while (!s.channel().isHealthy()) job.pollWait();
        job.setStatus(RerouteStatus.RUNNING);
    }

    /** All or nothing; {@code WAITING_LOCK} holds none. After {@code lock-wait} the job is {@code INTERRUPTED}. */
    private void acquireLocks() throws Exception {
        long deadline = System.nanoTime() + s.settings().getLockWait().toNanos();
        while (!job.locks.tryAcquireAll()) {
            if (System.nanoTime() - deadline >= 0) {
                throw new Stop(RerouteStatus.INTERRUPTED, "lock-wait", "the locks " + job.locks.targets()
                        + " stayed busy for " + s.settings().getLockWait());
            }
            job.setStatus(RerouteStatus.WAITING_LOCK);
            job.pollWait();
        }
        if (job.status == RerouteStatus.WAITING_LOCK) {
            try {
                job.setStatus(RerouteStatus.RUNNING);
            } catch (SQLException | RuntimeException e) {
                job.locks.releaseAll();
                throw e;
            }
        }
    }
}
