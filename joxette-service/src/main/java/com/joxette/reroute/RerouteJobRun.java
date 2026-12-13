package com.joxette.reroute;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.CompactionService;
import com.joxette.db.SchemaManager;
import com.joxette.management.TopicMode;
import com.joxette.replay.CassetteLifecycleService.RebuildResult;
import com.joxette.reroute.RerouteJob.RerouteError;
import com.joxette.telemetry.MaintenanceObservation;
import io.micrometer.observation.Observation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;

/**
 * One run of one re-route job (spec 11.5, 11.10–11.13, delta 5): claim, pin and wait for the rules
 * ({@code WAITING_CONFIG}), then segment by segment: plan, and chunk by chunk ({@link ChunkStep}) apply; after each
 * segment a flush of the job's tables ({@link JobFlush}) and a threshold compaction request; a whole-topic job ends
 * with the per-type {@code known_entities} rebuild.
 * Every status write is conditional on the row not being terminal, so a cancel the service finished meanwhile wins.
 */
final class RerouteJobRun {

    private static final Logger log = LoggerFactory.getLogger(RerouteJobRun.class);
    static final String SUPERSEDED_REASON = "superseded-rules";

    /** Ends the run with {@code status}; {@code persisted}: the row already is final, write nothing. */
    static final class Stop extends RuntimeException {
        final RerouteStatus status;
        final String reason;
        final boolean persisted;

        Stop(RerouteStatus status, String reason, String message) {
            this(status, reason, message, false);
        }

        private Stop(RerouteStatus status, String reason, String message, boolean persisted) {
            super(message, null, false, false);
            this.status = status;
            this.reason = reason;
            this.persisted = persisted;
        }

        static Stop alreadyFinal() {
            return new Stop(RerouteStatus.CANCELLED, null, "the job was finished elsewhere", true);
        }
    }

    final RerouteServices s;
    final String jobId;
    final Consumer<RerouteJob> afterChunk;
    final RerouteTimings timings;

    // The job as this run knows it; written with persist()
    RerouteJob base;
    RerouteStatus status;
    RerouteCounts counts = RerouteCounts.zero();
    RerouteProgress progress = RerouteProgress.initial();
    boolean approximate;
    boolean stale;
    /** {@link #stale} was set during this run (a stale flag loaded from an earlier run is not). */
    private boolean staleThisRun;
    /** The end-of-job rebuild of {@link #rebuildTypes()} ran and succeeded in this run. */
    private boolean rebuilt;
    String pinnedJson;
    Instant startedAt;

    PinnedRules pinned;
    RerouteScope scope;
    List<String> routed;
    boolean entityOnly;
    Connection conn;
    ReroutePlanner planner;
    RerouteLocks locks;
    JobFlush flush;
    Observation observation;
    private long nextApplyNotBefore;
    private long runStartNanos;
    private long messagesDoneThisRun;

    RerouteJobRun(RerouteServices s, String jobId, Consumer<RerouteJob> afterChunk) {
        this(s, jobId, afterChunk, RerouteTimings.NONE);
    }

    RerouteJobRun(RerouteServices s, String jobId, Consumer<RerouteJob> afterChunk, RerouteTimings timings) {
        this.s = s;
        this.jobId = jobId;
        this.afterChunk = afterChunk;
        this.timings = timings;
    }

    String topic() {
        return base.topic();
    }

    // ------------------------------------------------------------------------------------------------------------
    // Lifecycle
    // ------------------------------------------------------------------------------------------------------------

    void run() throws SQLException {
        if (!claim()) return;
        s.metrics().jobStarted();
        Throwable failure = null;
        observation = Observation.createNotStarted("joxette.reroute", s.metrics().observations())
                .contextualName("joxette.reroute")
                .highCardinalityKeyValue(MaintenanceObservation.MAINTENANCE, "true")
                .highCardinalityKeyValue(MaintenanceObservation.RUN_ID, jobId)
                .highCardinalityKeyValue("topic", topic())
                .start();
        try (Connection c = s.openJobConnection()) {
            conn = c;
            planner = s.planner(c);
            execute();
            end(RerouteStatus.SUCCEEDED, null, null);   // every chunk applied: a late cancel changes nothing
        } catch (Stop stop) {
            if (!stop.persisted) end(stop.status, stop.reason, stop.getMessage());
        } catch (RerouteFailure f) {
            end(RerouteStatus.FAILED, f.reason(), f.getMessage());
        } catch (InterruptedException e) {
            end(RerouteStatus.INTERRUPTED, "shutdown", "the job's thread was interrupted (shutdown)");
        } catch (Exception e) {
            failure = e;
            log.warn("Re-route job {} on topic '{}' failed", jobId, topic(), e);
            end(RerouteStatus.INTERRUPTED, "error", e.toString());
        } catch (Error e) {
            failure = e;
            end(RerouteStatus.INTERRUPTED, "error", e.toString());
            throw e;
        } finally {
            s.metrics().jobEnded();
            Map<String, Object> attrs = counts.attributes();
            attrs.put("status", status);
            attrs.put("chunks_done", progress.chunksDone());
            attrs.put("known_entities_approximate", approximate);
            attrs.put("known_entities_stale", stale);
            MaintenanceObservation.finish(observation, failure, attrs);
        }
    }

    /** {@code PENDING} → {@code WAITING_CONFIG}, conditional; a job cancelled while pending never starts. */
    private boolean claim() throws SQLException {
        RerouteJob j = s.jobs().find(jobId).orElse(null);
        if (j == null || j.status() != RerouteStatus.PENDING) return false;
        if (j.cancelRequested()) {
            s.jobs().transition(jobId, Set.of(RerouteStatus.PENDING), RerouteStatus.CANCELLED, Instant.now());
            return false;
        }
        if (!s.jobs().transition(jobId, Set.of(RerouteStatus.PENDING), RerouteStatus.WAITING_CONFIG, null)) return false;
        base = s.jobs().find(jobId).orElse(null);
        if (base == null) return false;
        status = RerouteStatus.WAITING_CONFIG;
        counts = base.counts() == null ? RerouteCounts.zero() : base.counts();
        progress = base.progress() == null ? RerouteProgress.initial() : base.progress();
        approximate = base.knownEntitiesApproximate();
        stale = base.knownEntitiesStale();
        pinnedJson = base.pinnedJson();
        startedAt = base.startedAt() != null ? base.startedAt() : Instant.now();
        // The stored scope: for a whole-topic job the service stored every scope the topic supports (index only when
        // it has entity rules or indexed fields). An empty one (never written by the service) means both.
        scope = base.scope() == null || base.scope().isEmpty() ? RerouteScope.BOTH : RerouteScope.of(base.scope());
        return true;
    }

    private void execute() throws Exception {
        persist();   // node and startedAt
        if (base.cancelRequested()) throw new Stop(RerouteStatus.CANCELLED, null, "cancelled");
        boolean resuming = progress.segment() != null;
        pinned = awaitRules();
        routed = List.copyOf(new TreeSet<>(pinned.bucketCounts().keySet()));
        entityOnly = TopicMode.ENTITY_ONLY.getValue().equals(pinned.mode());
        requireEntityTables();
        locks = new RerouteLocks(s.locks(), lockTargets());
        flush = new JobFlush(this, routed, lakeTableExists(generalTable()) ? generalTable() : null);

        long t = System.nanoTime();
        Instant[] window = window(resuming);
        log.info("Re-route job {} started: topic '{}', window {}, scope {}, pinned stamp {}{}", jobId, topic(),
                window == null ? "(empty)" : window[0] + " .. " + window[1], base.scope(), pinned.stamp(),
                resuming ? " (resumed)" : "");
        setStatus(RerouteStatus.RUNNING);
        if (window == null) return;

        List<Segment> segments = afterLastApplied(segments(window[0], window[1]));
        timings.since(RerouteTimings.Phase.SEGMENTS, t);
        int first = resuming ? progress.segment().index() : 0;
        long total = resuming && progress.messagesTotal() > 0 ? progress.messagesTotal()
                : progress.messagesDone() + segments.stream().mapToLong(Segment::rows).sum();
        progress = new RerouteProgress(progress.chunksDone(), total, progress.messagesDone(), progress.currentChunk(),
                progress.segment(), null, progress.lastApplied());
        runStartNanos = System.nanoTime();
        ChunkStep step = new ChunkStep(this);
        for (int i = 0; i < segments.size(); i++) {
            Segment seg = segments.get(i);
            progress = new RerouteProgress(progress.chunksDone(), progress.messagesTotal(), progress.messagesDone(),
                    progress.currentChunk(), new RerouteProgress.Segment(first + i, first + segments.size(), seg.from(),
                    seg.to()), progress.etaSeconds(), progress.lastApplied());
            persist();
            step.runSegment(seg);
            flush.flushIfDue(true);   // review S7: before the compaction request, so it finds nothing inlined
            long c = System.nanoTime();
            requestCompaction();
            timings.since(RerouteTimings.Phase.COMPACTION_REQUEST, c);
        }
        progress = new RerouteProgress(progress.chunksDone(), progress.messagesDone(), progress.messagesDone(),
                progress.currentChunk(), progress.segment(), 0L, progress.lastApplied());
        if ((!segments.isEmpty() || progress.chunksDone() > 0) && !rebuildTypes().isEmpty()) {
            long r = System.nanoTime();
            rebuildKnownEntities();
            timings.since(RerouteTimings.Phase.REBUILD, r);
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // Rules: WAITING_CONFIG
    // ------------------------------------------------------------------------------------------------------------

    /**
     * A new job waits until the router routes the topic by the rules in storage, then pins them; a resumed job keeps
     * its pin. Then {@link RulesGate}: no batch routed under an older generation still in flight.
     */
    private PinnedRules awaitRules() throws Exception {
        long deadline = System.nanoTime() + s.settings().getConfigSyncTimeout().toNanos();
        PinnedRules p;
        if (pinnedJson != null) {
            p = PinnedRules.fromJson(pinnedJson);
            if (!p.stillCurrent(s.router(), s.config(), s.index())) {
                throw new Stop(RerouteStatus.SUPERSEDED, SUPERSEDED_REASON, "the pinned rules are no longer current");
            }
        } else {
            while (true) {
                p = PinnedRules.capture(s.router(), topic());
                if (p.stillCurrent(s.router(), s.config(), s.index())) break;
                if (System.nanoTime() - deadline >= 0) {
                    throw new RerouteFailure("config-not-applied",
                            "the router did not load the saved rules within " + s.settings().getConfigSyncTimeout(), null);
                }
                pollWait();
            }
            pinnedJson = p.toJson();
            persist();
        }
        while (true) {
            long left = deadline - System.nanoTime();
            try {
                s.gate().awaitApplied(p, Duration.ofNanos(Math.max(0, Math.min(left, poll().toNanos()))));
                return p;
            } catch (RerouteFailure f) {
                if (Thread.interrupted()) throw new InterruptedException("interrupted while waiting for the rules");
                if (left <= 0) throw f;
                checkCancel();
            }
        }
    }

    private void requireEntityTables() throws SQLException {
        for (String type : routed) {
            if (!lakeTableExists("entity_" + SchemaManager.normalize(type))) {
                throw new RerouteFailure("missing-table", "entity type '" + type + "' has no table "
                        + "lake.main.entity_" + SchemaManager.normalize(type), null);
            }
        }
    }

    boolean lakeTableExists(String table) throws SQLException {
        synchronized (conn) {
            return ReroutePlanner.lakeTableExists(conn, table);
        }
    }

    private String generalTable() {
        return "general_" + SchemaManager.normalize(topic());
    }

    /** Spec 11.5 step 2 lock order. */
    private List<String> lockTargets() throws SQLException {
        List<String> targets = new ArrayList<>();
        for (String type : routed) targets.add(CompactionLockManager.targetForEntityType(type));
        if (lakeTableExists(generalTable())) CompactionLockManager.targetForLakeTable(generalTable()).ifPresent(targets::add);
        return targets;
    }

    // ------------------------------------------------------------------------------------------------------------
    // Window, segments, after the segments
    // ------------------------------------------------------------------------------------------------------------

    /** {@code [from, to)} or null when empty; {@code to} is the claim time at most, a resume starts at its segment. */
    private Instant[] window(boolean resuming) throws SQLException {
        Instant to = base.wholeTopic() || base.to() == null || base.to().isAfter(startedAt) ? startedAt : base.to();
        Instant from;
        if (resuming) {
            from = progress.segment().from();
        } else if (base.wholeTopic()) {
            from = planner.oldest(topic(), entityOnly, sourceTypes());
        } else {
            from = base.from();
        }
        return from == null || !from.isBefore(to) ? null : new Instant[]{from, to};
    }

    /** Entity tables an {@code entity_only} topic's messages come from: the routed and the extra source types. */
    List<String> sourceTypes() {
        TreeSet<String> all = new TreeSet<>(routed);
        if (base.sourceTypes() != null) all.addAll(base.sourceTypes());
        return List.copyOf(all);
    }

    private List<Segment> segments(Instant from, Instant to) throws SQLException {
        long max = s.settings().getMaxWindowMessages();
        return entityOnly ? planner.segments(topic(), sourceTypes(), from, to, max)
                : planner.segments(topic(), from, to, max);
    }

    /** Spec 11.10 / delta 5.5: a threshold-style run over the routed types and the general table, per segment. */
    private void requestCompaction() {
        List<String> targets = new ArrayList<>(routed);
        if (!entityOnly) targets.add(CompactionService.GENERAL_TARGET_PREFIX + topic());
        try {
            var outcome = s.compaction().trigger(targets);
            log.debug("Re-route job {}: compaction of {} requested: {}", jobId, targets, outcome);
        } catch (RuntimeException e) {
            log.warn("Re-route job {}: could not request compaction of {}: {}", jobId, targets, e.toString());
        }
    }

    private void rebuildKnownEntities() throws SQLException {
        setStatus(RerouteStatus.REBUILDING_KNOWN_ENTITIES);
        Set<String> types = rebuildTypes();
        try {
            RebuildResult r = s.lifecycle().rebuildKnownEntities(new TreeSet<>(types), conn);
            approximate |= r.approximate();
            rebuilt = true;
            // Recomputed from the rows: whatever an earlier run left stale (deltas it skipped for this rebuild, an
            // unfinished apply that has ended since) is settled; something this run marked stays.
            if (stale && !staleThisRun) {
                log.info("Re-route job {}: known_entities rebuilt, the stale flag of an earlier run is cleared", jobId);
            }
            stale = staleThisRun;
        } catch (SQLException | RuntimeException e) {
            markStale("the known_entities rebuild of " + types + " failed: " + e);
        }
    }

    /**
     * The entity types the end-of-job {@code known_entities} rebuild covers: the routed types of a whole-topic job, empty
     * for a window job or before the rules are pinned. Their per-chunk deltas are left out ({@code ChunkStep}), which
     * marks the job approximate for every chunk with entity changes; the rebuild replaces them. A job that ends without
     * the rebuild after applying chunks is marked stale ({@code end}); a successful rebuild on a resumed run clears that.
     */
    Set<String> rebuildTypes() {
        if (base == null || !base.wholeTopic() || routed == null || routed.isEmpty()) return Set.of();
        return Set.copyOf(routed);
    }

    // ------------------------------------------------------------------------------------------------------------
    // State, persistence, waiting
    // ------------------------------------------------------------------------------------------------------------

    RerouteJob snapshot(RerouteStatus st, Instant finishedAt, RerouteError error) {
        return new RerouteJob(jobId, base.topic(), base.from(), base.to(), base.wholeTopic(), base.scope(),
                base.sourceTypes(), st, s.locks().getInstanceId(), base.createdAt(), startedAt, finishedAt, pinnedJson,
                progress, counts, approximate, stale, base.confirmPreLedgerErasures(), base.cancelRequested(), error);
    }

    RerouteJob snapshot() {
        return snapshot(status, null, null);
    }

    /** Writes the job; a row that became terminal meanwhile (the service cancelled it) stops the run. */
    void persist() throws SQLException {
        if (!s.jobs().updateIfActive(snapshot())) throw Stop.alreadyFinal();
    }

    void setStatus(RerouteStatus st) throws SQLException {
        if (status == st) return;
        status = st;
        persist();
    }

    private boolean cancelRequestedQuietly() {
        try {
            return s.jobs().find(jobId).map(RerouteJob::cancelRequested).orElse(false);
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    /** Between chunks and while waiting: a requested cancel ends the run. */
    void checkCancel() throws SQLException {
        RerouteJob row = s.jobs().find(jobId).orElse(null);
        if (row == null || row.status().terminal()) throw Stop.alreadyFinal();
        if (row.cancelRequested()) throw new Stop(RerouteStatus.CANCELLED, null, "cancelled");
    }

    Duration poll() {
        return s.settings().getPollInterval();
    }

    void pollWait() throws InterruptedException, SQLException {
        Thread.sleep(poll());
        checkCancel();
    }

    /** {@code pause-min-gap} after the previous apply ended, whatever its outcome. */
    void awaitGap() throws InterruptedException {
        if (Thread.interrupted()) throw new InterruptedException("interrupted between chunks");
        long wait = nextApplyNotBefore - System.nanoTime();
        if (nextApplyNotBefore != 0 && wait > 0) Thread.sleep(Duration.ofNanos(wait));
    }

    void applyEnded() {
        long next = System.nanoTime() + s.settings().getPauseMinGap().toNanos();
        nextApplyNotBefore = next == 0 ? 1 : next;
    }

    void addCounts(RerouteCounts delta) {
        counts = counts.plus(delta);
    }

    void markStale(String why) {
        if (!stale) log.warn("Re-route job {} on topic '{}': known_entities counts are stale: {}", jobId, topic(), why);
        stale = true;
        staleThisRun = true;
    }

    /**
     * A resumed job continues after {@code progress.lastApplied} (spec 11.12): segments wholly at or before it are
     * dropped and the one holding it starts just after it. Rows recorded there since are left to the next job.
     */
    List<Segment> afterLastApplied(List<Segment> segments) {
        Position last = progress.lastApplied();
        if (last == null) return segments;
        Position next = new Position(last.partition(), last.offset() + 1, last.kafkaTimestamp());
        List<Segment> out = new ArrayList<>();
        for (Segment seg : segments) {
            boolean wholeBefore = seg.upper() != null ? seg.upper().compareTo(next) <= 0
                    : !last.kafkaTimestamp().isBefore(seg.to());
            if (wholeBefore) continue;
            if (!seg.from().isAfter(last.kafkaTimestamp())) {   // it may hold positions at or before last
                Position lower = seg.lower() == null || seg.lower().compareTo(next) < 0 ? next : seg.lower();
                seg = new Segment(seg.topic(), seg.entityOnly(), seg.from(), seg.to(), lower, seg.upper(), seg.rows());
            }
            out.add(seg);
        }
        return out;
    }

    /** After an applied chunk of {@code messages} positions, from {@code first} to {@code last} (null: none). */
    void chunkDone(long messages, Position first, Position last) throws SQLException {
        Instant from = first == null ? null : first.kafkaTimestamp();
        Instant to = last == null ? null : last.kafkaTimestamp();
        messagesDoneThisRun += messages;
        long done = progress.messagesDone() + messages;
        long left = Math.max(0, progress.messagesTotal() - done);
        Long eta = null;
        if (messagesDoneThisRun > 0) {
            double perMessage = (System.nanoTime() - runStartNanos) / 1e9 / messagesDoneThisRun;
            eta = Math.round(perMessage * left);
        }
        progress = new RerouteProgress(progress.chunksDone() + 1, Math.max(progress.messagesTotal(), done), done,
                from == null ? progress.currentChunk() : new RerouteProgress.Chunk(from, to), progress.segment(), eta,
                last == null ? progress.lastApplied() : last);
        persist();
        if (progress.chunksDone() % 10 == 0) {
            log.info("Re-route job {} on topic '{}': {} chunks, {} of {} messages, {} rows inserted, {} deleted",
                    jobId, topic(), progress.chunksDone(), done, progress.messagesTotal(), counts.entityRowsInserted(),
                    counts.entityRowsDeleted());
        }
        observation.event(Observation.Event.of("joxette.reroute.chunk"));
        afterChunk.accept(snapshot());
    }

    /** The final write and log; INTERRUPTED, SUPERSEDED and FAILED are WARN. */
    private void end(RerouteStatus st, String reason, String message) {
        boolean interrupted = Thread.interrupted();   // so the final write isn't refused for a pending interrupt
        if (st == RerouteStatus.INTERRUPTED && cancelRequestedQuietly()) {
            st = RerouteStatus.CANCELLED;   // a stopped job that was being cancelled is cancelled, not resumable
            reason = null;
        }
        status = st;
        if (st != RerouteStatus.SUCCEEDED && !rebuilt && progress.chunksDone() > 0 && !rebuildTypes().isEmpty()) {
            // Its chunks left their deltas to a rebuild that has not run. Also INTERRUPTED: the job may be cancelled
            // later without passing through here (service, startup recovery) or never be resumable; a resume that
            // completes the rebuild clears it.
            markStale("the job ended " + st + " before its known_entities rebuild");
        }
        try {
            RerouteError error = reason == null ? null : new RerouteError(reason, message);
            s.jobs().updateIfActive(snapshot(st, Instant.now(), error));
        } catch (SQLException | RuntimeException e) {
            log.warn("Re-route job {}: could not record its end ({}): {}", jobId, st, e.toString());
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
        String line = "Re-route job " + jobId + " on topic '" + base.topic() + "' ended " + st
                + (reason == null ? "" : " (" + reason + ": " + message + ")") + " after " + progress.chunksDone()
                + " chunks: " + counts;
        if (st == RerouteStatus.INTERRUPTED || st == RerouteStatus.SUPERSEDED || st == RerouteStatus.FAILED) {
            log.warn(line);
        } else {
            log.info(line);
        }
    }
}
