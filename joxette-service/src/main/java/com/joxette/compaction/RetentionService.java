package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import com.joxette.db.SchemaManager;
import com.joxette.index.EntityRowsScrub;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.DuckLakeWriteChannel;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMode;
import com.joxette.telemetry.MaintenanceObservation;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.DependsOn;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.time.*;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Enforces data retention policies by deleting DuckLake rows older than the
 * {@code retention_days} configured for each topic and entity type.
 *
 * <h2>Retention scope per topic</h2>
 * <ul>
 *   <li>{@code lake.main.general_<topic>} — rows deleted where
 *       {@code recorded_at < now() - retention_days}</li>
 *   <li>{@code lake.main.entity_<type>} rows of that topic whose general rows go — {@code metadata} set to NULL in the
 *       same transaction (spec 8.3, {@link EntityRowsScrub#scrubForGeneralDelete})</li>
 * </ul>
 *
 * <h2>Retention scope per entity type</h2>
 * <ul>
 *   <li>{@code lake.main.entity_<type>} — rows deleted where
 *       {@code recorded_at < now() - retention_days}</li>
 *   <li>{@code known_entities} — rows deleted where
 *       {@code entity_type = ? AND last_seen < now() - retention_days}</li>
 *   <li>{@code lake.main.general_<topic>} of a routing topic whose retention is longer — {@code metadata} set to NULL
 *       on the rows at the deleted entity rows' positions, in the same transaction as the entity delete, so the
 *       metadata index stops naming ids the entity table no longer has (spec 8.3)</li>
 *   <li>{@code lake.main.entity_<other type>} rows of the same messages — {@code metadata} set to NULL in that
 *       transaction too, so a message's general and entity rows keep carrying the same metadata
 *       ({@link EntityRowsScrub})</li>
 * </ul>
 *
 * <p>"now" is the injected {@link Clock}; every cutoff is a bound parameter.
 *
 * <p>Every run is recorded in {@code retention_history}.  Topics or entity
 * types with {@code retention_days IS NULL} are silently skipped.
 *
 * <p>An {@link AtomicBoolean} guard prevents overlapping runs.
 */
@Service
@DependsOn("dbSchemaManager")
public class RetentionService {

    private static final Logger log = LoggerFactory.getLogger(RetentionService.class);

    private final Connection duckDB;
    /**
     * Retention's own connection for the work that reaches object storage — lake DELETEs,
     * {@code ducklake_rewrite_data_files}, {@code CHECKPOINT} — synchronised on itself.
     * A slow or wedged S3 call can then only hold this monitor, never the shared
     * {@link #duckDB} one that recording, replay and health checks depend on (same
     * reasoning as {@code DuckDBConfig#compactionDuckDbConnection}). Run bookkeeping in
     * {@code retention_history} is local and quick, so it stays on {@link #duckDB}.
     */
    private final Connection lake;
    private final ConfigRepository configRepo;
    private final JoxetteProperties props;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Counter entityRowsCounter;
    private final Counter generalRowsCounter;
    private final Counter knownEntitiesRowsCounter;
    private final Timer retentionTimer;
    /** Keeps retention's deletes/rewrites apart from compaction, which runs on its own connection. */
    private final CompactionLockManager compactionLocks;
    /** Source of "now" for entity retention cutoffs, bound into the scrub and the delete alike. */
    private final Clock clock;
    /** Fallback for an entity type starved of commits by the recorders; null in tests that don't need it. */
    private final DuckLakeWriteChannel writeChannel;

    @Autowired
    public RetentionService(Connection duckDB,
                             @Qualifier("retentionDuckDbConnection") Connection lake,
                             ConfigRepository configRepo, JoxetteProperties props,
                             JoxetteMetrics joxetteMetrics, CompactionLockManager compactionLocks,
                             DuckLakeWriteChannel writeChannel) {
        this(duckDB, lake, configRepo, props, joxetteMetrics, compactionLocks, Clock.systemUTC(), writeChannel);
    }

    /** With the clock retention cutoffs are computed from (tests pin it) and no drain fallback. */
    public RetentionService(Connection duckDB, Connection lake, ConfigRepository configRepo, JoxetteProperties props,
                            JoxetteMetrics joxetteMetrics, CompactionLockManager compactionLocks, Clock clock) {
        this(duckDB, lake, configRepo, props, joxetteMetrics, compactionLocks, clock, null);
    }

    /**
     * @param writeChannel runs an entity type's scrub + delete on the drain VT when retention's own transaction keeps
     *                     losing commit races to the recorders; null disables that fallback
     */
    public RetentionService(Connection duckDB, Connection lake, ConfigRepository configRepo, JoxetteProperties props,
                            JoxetteMetrics joxetteMetrics, CompactionLockManager compactionLocks, Clock clock,
                            DuckLakeWriteChannel writeChannel) {
        this.writeChannel              = writeChannel;
        this.clock                     = clock;
        this.duckDB                    = duckDB;
        this.lake                      = lake;
        this.compactionLocks           = compactionLocks;
        this.configRepo                = configRepo;
        this.props                     = props;
        this.entityRowsCounter         = joxetteMetrics.retentionRowsDeleted("entity");
        this.generalRowsCounter        = joxetteMetrics.retentionRowsDeleted("general");
        this.knownEntitiesRowsCounter  = joxetteMetrics.retentionRowsDeleted("known_entities");
        this.retentionTimer            = joxetteMetrics.retentionDuration();
    }

    // =========================================================================
    // Public API
    // =========================================================================

    public boolean isRunning() {
        return running.get();
    }

    /**
     * Convenience entry point used by the scheduler.
     * Silently skips if a retention run is already in progress.
     */
    public void runScheduled() {
        if (!running.compareAndSet(false, true)) {
            log.warn("Skipping scheduled retention: a run is still in progress");
            return;
        }
        long runId;
        try {
            runId = insertRunRecord(TriggerSource.SCHEDULED);
        } catch (SQLException e) {
            running.set(false);
            log.error("Failed to insert retention run record", e);
            return;
        }
        executeRun(runId);
    }

    /**
     * Atomically marks a new run as started and inserts a {@code "running"} row
     * in {@code retention_history}.
     *
     * @throws com.joxette.api.error.ConflictException if a retention run is already in progress
     */
    public RetentionRun beginRun(TriggerSource triggeredBy) throws SQLException {
        if (!running.compareAndSet(false, true)) {
            throw com.joxette.api.error.ConflictException.retentionAlreadyRunning();
        }
        long id = insertRunRecord(triggeredBy);
        return getRunById(id);
    }

    private volatile ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    @Autowired(required = false)
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        this.observationRegistry = observationRegistry;
    }

    private TriggerSource triggerOf(long runId) {
        try {
            return getRunById(runId).triggeredBy();
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Performs the actual retention work for a run started with {@link #beginRun}.
     * Always resets the running flag on exit, even on error.
     */
    public void executeRun(long runId) {
        long entityRows = 0;
        long generalRows = 0;
        long knownEntitiesRows = 0;
        Throwable failure = null;
        long start = System.nanoTime();
        Observation observation = null;
        try {
            // Started inside the try so a throwing observation handler fails the run
            // through the normal path and still reaches the cleanup in finally.
            observation = MaintenanceObservation.start(
                    "joxette.retention", observationRegistry, runId, triggerOf(runId));
            try (Observation.Scope ignored = observation.openScope()) {
                // One "now" per run: every cutoff of the run derives from it.
                Instant now = clock.instant();
                Set<String> topicsRetained = new HashSet<>();
                generalRows = enforceTopicRetention(now, topicsRetained);
                long[] entityCounts = enforceEntityRetention(now, topicsRetained);
                entityRows        = entityCounts[0];
                knownEntitiesRows = entityCounts[1];
                checkpoint();
                generalRowsCounter.increment(generalRows);
                entityRowsCounter.increment(entityRows);
                knownEntitiesRowsCounter.increment(knownEntitiesRows);
                retentionTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
                updateRunRecord(runId, RunStatus.COMPLETED, entityRows, generalRows, knownEntitiesRows, null);
                log.info("Retention run {} completed: {} general rows, {} entity rows, {} known_entities rows deleted",
                        runId, generalRows, entityRows, knownEntitiesRows);
            }
        } catch (Exception e) {
            failure = e;
            log.error("Retention run {} failed", runId, e);
            retentionTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
            try {
                updateRunRecord(runId, RunStatus.FAILED, entityRows, generalRows, knownEntitiesRows, e.getMessage());
            } catch (SQLException se) {
                log.error("Failed to update retention_history for run {}", runId, se);
            }
        } catch (Error e) {
            failure = e;
            throw e;
        } finally {
            running.set(false);
            Map<String, Object> attrs = new LinkedHashMap<>();
            attrs.put("entity_rows_deleted", entityRows);
            attrs.put("general_rows_deleted", generalRows);
            attrs.put("known_entities_deleted", knownEntitiesRows);
            attrs.put("error_message", failure == null ? null : failure.getMessage());
            if (observation != null) {
                MaintenanceObservation.finish(observation, failure, attrs);
            }
        }
    }

    public List<RetentionRun> getHistory(int limit) throws SQLException {
        List<RetentionRun> result = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    SELECT id, started_at, completed_at, status, triggered_by,
                           entity_rows_deleted, general_rows_deleted, known_entities_deleted, error_message
                    FROM retention_history
                    ORDER BY started_at DESC
                    LIMIT ?
                    """)) {
                ps.setInt(1, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) result.add(mapRun(rs));
                }
            }
        }
        return result;
    }

    public RetentionRun getRunById(long id) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    SELECT id, started_at, completed_at, status, triggered_by,
                           entity_rows_deleted, general_rows_deleted, known_entities_deleted, error_message
                    FROM retention_history WHERE id = ?
                    """)) {
                ps.setLong(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) return mapRun(rs);
                    throw com.joxette.api.error.ResourceNotFoundException.retentionRun(id);
                }
            }
        }
    }

    public RetentionStatus getStatus() throws SQLException {
        RetentionRun lastRun = queryLastRun();
        Instant nextScheduledRun = computeNextScheduledRun();
        return new RetentionStatus(lastRun, nextScheduledRun, running.get());
    }

    // =========================================================================
    // Retention enforcement
    // =========================================================================

    /** @param retained receives each topic whose general-table delete ran this run (not skipped, not failed) */
    private long enforceTopicRetention(Instant now, Set<String> retained) throws SQLException {
        List<TopicConfig> topics = configRepo.listTopics();
        long total = 0;
        for (TopicConfig tc : topics) {
            if (tc.retentionDays() == null) continue;
            // Only general-mode topics have a cassette table; entity_only topics skip this
            if (tc.mode() == TopicMode.ENTITY_ONLY) continue;
            String target = CompactionLockManager.targetForLakeTable(
                    "general_" + SchemaManager.normalize(tc.topic())).orElseThrow();
            if (!compactionLocks.tryAcquireExclusive(target)) {
                log.info("Retention: skipping topic '{}' — compaction is in progress on it (will retry next run)",
                        tc.topic());
                continue;
            }
            List<String> held = new ArrayList<>(List.of(target));
            boolean[] releaseLater = {false};
            try {
                long deleted = deleteFromGeneralCassette(tc.topic(), cutoff(now, tc.retentionDays()), held, releaseLater);
                if (deleted < 0) continue;
                retained.add(tc.topic());
                if (deleted > 0) {
                    log.debug("Retention: deleted {} rows from general cassette for topic '{}' (retention={} days)",
                            deleted, tc.topic(), tc.retentionDays());
                    rewriteGeneralCassette(tc.topic());
                }
                total += deleted;
            } catch (Exception e) {
                log.warn("Retention: skipping topic '{}' due to error: {}", tc.topic(), e.getMessage());
                // Continue with remaining topics rather than aborting the entire run
            } finally {
                // a drain task still running after an interrupted wait releases them when it ends
                if (!releaseLater[0]) held.forEach(compactionLocks::releaseExclusive);
            }
        }
        return total;
    }

    /**
     * Deletes the topic's general rows recorded before {@code cutoff}. Spec 8.3: in the same transaction, the entity rows
     * those general rows leave behind get {@code metadata = NULL} ({@link EntityRowsScrub#scrubForGeneralDelete}), so
     * entity lanes still count those messages (arm F) instead of dropping them; the entity types holding such rows are
     * locked first (one busy → the topic is skipped this run). Conflicts are retried, then run on the drain
     * ({@link #lakeTransaction}).
     *
     * @param held receives the entity types' locks next to the general table's
     * @return rows deleted, or -1 when the delete was skipped (no such table, a lock busy, an error)
     */
    private long deleteFromGeneralCassette(String topic, OffsetDateTime cutoff, List<String> held, boolean[] releaseLater) {
        String generalTable = "general_" + SchemaManager.normalize(topic);
        String tableName = "lake.main." + generalTable;
        EntityRowsScrub.GeneralDelete delete = EntityRowsScrub.GeneralDelete.recordedBefore(cutoff);
        try {
            List<String> scrubTypes;
            synchronized (lake) {
                if (!generalTableExists(topic)) {
                    // Table may not exist if it was never created (e.g. entity_only reconfigured later)
                    log.warn("Retention skipped for general cassette '{}': no such table", tableName);
                    return -1;
                }
                scrubTypes = EntityRowsScrub.typesForGeneralDelete(lake, topic, generalTable, delete);
            }
            String busy = acquireEntityTargets(scrubTypes, held);
            if (busy != null) {
                log.info("Retention: skipping topic '{}' — compaction is in progress on {} (will retry next run)",
                        topic, busy);
                return -1;
            }
            Set<String> locked = Set.copyOf(scrubTypes);
            long[] counts = lakeTransaction("topic '" + topic + "'", (tx, c) -> {
                c[2] = EntityRowsScrub.scrubForGeneralDelete(tx, topic, generalTable, delete, locked);
                try (PreparedStatement ps = tx.prepareStatement("DELETE FROM " + tableName + " WHERE recorded_at < ?")) {
                    ps.setObject(1, cutoff);
                    c[1] = ps.executeUpdate();
                }
            }, held, releaseLater);
            if (counts[2] > 0) {
                log.info("Retention: cleared index metadata on {} entity row(s) of topic '{}' whose general rows expired",
                        counts[2], topic);
            }
            return counts[1];
        } catch (SQLException | RuntimeException e) {
            log.warn("Retention skipped for general cassette '{}': {}", tableName, e.getMessage());
            DuckDbSession.rollbackQuietly(lake, "retention: general cassette " + tableName);
            return -1;
        }
    }

    /** @return {@code [entityRowsDeleted, knownEntitiesDeleted]} */
    private long[] enforceEntityRetention(Instant now, Set<String> topicsRetained) throws SQLException {
        List<EntityTypeConfig> entities = configRepo.listEntityTypes();
        Map<String, Integer> topicRetention = new LinkedHashMap<>();
        for (TopicConfig tc : configRepo.listTopics()) topicRetention.put(tc.topic(), tc.retentionDays());
        long entityRows = 0;
        long knownEntitiesRows = 0;
        for (EntityTypeConfig etc : entities) {
            if (etc.retentionDays() == null) continue;
            int days    = etc.retentionDays();
            String type = etc.entityType();
            SchemaManager.validateEntityType(type);
            String target = CompactionLockManager.targetForEntityType(type);
            if (!compactionLocks.tryAcquireExclusive(target)) {
                log.info("Retention: skipping entity type '{}' — compaction is in progress on it (will retry next run)",
                        type);
                continue;
            }
            List<String> held = new ArrayList<>(List.of(target));
            boolean[] releaseLater = {false};
            try {
                OffsetDateTime cutoff = cutoff(now, days);
                List<String> scrubTopics = topicsToScrub(type, days, cutoff, topicRetention, topicsRetained);
                List<String> scrubTypes;
                synchronized (lake) {
                    scrubTypes = EntityRowsScrub.typesToScrub(lake, type, EntityRowsScrub.Selection.recordedBefore(cutoff));
                }
                String busy = acquireGeneralTargets(scrubTopics, held);
                if (busy == null) busy = acquireEntityTargets(scrubTypes, held);
                if (busy != null) {
                    // Deleting the entity rows without scrubbing their messages' other rows would leave the index
                    // matching ids the entity table no longer has; wait for the next run instead.
                    log.info("Retention: skipping entity type '{}' — compaction is in progress on {} (will retry next run)",
                            type, busy);
                    continue;
                }
                long cassDeleted = scrubAndDeleteEntityRows(type, cutoff, scrubTopics, Set.copyOf(scrubTypes), held,
                        releaseLater);
                long keDeleted   = deleteFromKnownEntities(type, cutoff);
                if (cassDeleted > 0 || keDeleted > 0) {
                    log.debug("Retention: deleted {} entity rows, {} known_entities rows for type '{}' (retention={} days)",
                            cassDeleted, keDeleted, type, days);
                }
                if (cassDeleted > 0) {
                    rewriteEntityCassette(type);
                }
                entityRows        += cassDeleted;
                knownEntitiesRows += keDeleted;
            } catch (Exception e) {
                // Per-entity failure: log and continue so a transient S3 error on one
                // entity type does not cause the entire run to fail and restart from scratch.
                log.warn("Retention: skipping entity type '{}' due to error (will retry next schedule): {}",
                        type, e.getMessage());
                DuckDbSession.rollbackQuietly(lake, "retention: entity type " + type);
                DuckDbSession.rollbackQuietly(duckDB, "retention: known_entities for " + type);
            } finally {
                // a drain task still running after an interrupted wait releases them when it ends
                if (!releaseLater[0]) held.forEach(compactionLocks::releaseExclusive);
            }
        }
        return new long[]{entityRows, knownEntitiesRows};
    }

    /** {@code now - days}; {@code now} is read once per run from {@link #clock}. */
    private static OffsetDateTime cutoff(Instant now, int retentionDays) {
        return OffsetDateTime.ofInstant(now.minus(Duration.ofDays(retentionDays)), ZoneOffset.UTC);
    }

    /**
     * Spec 8.3 (metadata index): topics whose general rows outlive the entity rows this run deletes, i.e. the topics of
     * the expiring entity rows whose general table exists, unless this run's topic retention already deleted those
     * general rows: it ran for the topic ({@code topicsRetained}: configured, not entity_only, not skipped for a lock or
     * an error) with retention no longer than {@code entityDays}. Everything else (longer or no topic retention, an
     * unconfigured or entity_only topic that still has a general table, a topic skipped this run) is scrubbed.
     */
    private List<String> topicsToScrub(String type, int entityDays, OffsetDateTime cutoff,
                                       Map<String, Integer> topicRetention, Set<String> topicsRetained)
            throws SQLException {
        List<String> topics = new ArrayList<>();
        synchronized (lake) {
            try (PreparedStatement ps = lake.prepareStatement("SELECT DISTINCT topic FROM lake.main.entity_" + type
                    + " WHERE recorded_at < ? ORDER BY topic")) {
                ps.setObject(1, cutoff);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String topic = rs.getString(1);
                        Integer topicDays = topicRetention.get(topic);
                        if (topicsRetained.contains(topic) && topicDays != null && topicDays <= entityDays) continue;
                        if (generalTableExists(topic)) topics.add(topic);
                    }
                }
            }
        }
        return topics;
    }

    /** Must hold {@code synchronized(lake)}. */
    private boolean generalTableExists(String topic) throws SQLException {
        try (PreparedStatement ps = lake.prepareStatement("SELECT 1 FROM duckdb_tables()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ?")) {
            ps.setString(1, "general_" + SchemaManager.normalize(topic));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** Takes compaction's lock for each topic's general table into {@code held}; returns the busy target, or null. */
    private String acquireGeneralTargets(List<String> topics, List<String> held) throws SQLException {
        for (String topic : topics) {
            String target = CompactionLockManager.targetForLakeTable("general_" + SchemaManager.normalize(topic))
                    .orElseThrow();
            if (held.contains(target)) continue;
            if (!compactionLocks.tryAcquireExclusive(target)) return target;
            held.add(target);
        }
        return null;
    }

    /** Takes compaction's lock for each entity type into {@code held}; returns the busy target, or null. */
    private String acquireEntityTargets(List<String> types, List<String> held) throws SQLException {
        for (String type : types) {
            String target = CompactionLockManager.targetForEntityType(type);
            if (held.contains(target)) continue;
            if (!compactionLocks.tryAcquireExclusive(target)) return target;
            held.add(target);
        }
        return null;
    }

    static final int DELETE_COMMIT_ATTEMPTS = 5;
    private static final long DELETE_RETRY_BASE_DELAY_MS = 200;

    /**
     * In one lake transaction: {@code metadata = NULL} on the general rows of {@code scrubTopics} at the positions of the
     * entity rows older than {@code cutoff}, then the delete of those entity rows; retried when the commit conflicts with
     * a concurrent append. Each scrub is bounded by the expiring rows' {@code kafka_timestamp} range for that topic and
     * touches only rows that still have metadata, so once the entity rows are gone a repeat run updates nothing. The
     * same messages' rows in {@code scrubTypes}' entity tables get {@code metadata = NULL} too ({@link EntityRowsScrub}).
     *
     * @param held         the compaction locks taken for this type; released by the caller unless {@code releaseLater}
     *                     is set, when a drain task that is still running releases them as it ends
     * @return entity rows deleted
     */
    private long scrubAndDeleteEntityRows(String type, OffsetDateTime cutoff, List<String> scrubTopics,
                                          Set<String> scrubTypes, List<String> held, boolean[] releaseLater)
            throws SQLException {
        long[] counts = lakeTransaction("entity type '" + type + "'",
                (tx, c) -> scrubAndDelete(tx, type, cutoff, scrubTopics, scrubTypes, c), held, releaseLater);
        return logged(type, scrubTopics, counts);
    }

    /** Lake work run inside one transaction; fills {@code counts} (three slots, meaning per caller). */
    @FunctionalInterface
    private interface LakeWork {
        void run(Connection tx, long[] counts) throws SQLException;
    }

    /**
     * {@code work} in one transaction on retention's own connection, retried when the commit conflicts with a concurrent
     * append ({@link #DELETE_COMMIT_ATTEMPTS}, backoff from {@link #DELETE_RETRY_BASE_DELAY_MS}), then once on the
     * write channel's drain ({@link #onTheDrain}) when there is one.
     *
     * @param what  names the work in logs ("entity type 'order'", "topic 'orders'")
     * @param held  the compaction locks taken for it; released by the caller unless {@code releaseLater} is set, when a
     *              drain task that is still running releases them as it ends
     */
    private long[] lakeTransaction(String what, LakeWork work, List<String> held, boolean[] releaseLater)
            throws SQLException {
        DuckDbSession session = new DuckDbSession(lake);
        long started = System.nanoTime();
        for (int attempt = 1; ; attempt++) {
            try {
                long[] counts = new long[3];
                session.inTransaction("retention: " + what, conn -> work.run(conn, counts));
                return counts;
            } catch (SQLException e) {
                if (!DuckDbErrors.isCommitConflict(e)) throw e;
                if (attempt >= DELETE_COMMIT_ATTEMPTS) {
                    if (writeChannel == null) throw e;
                    return onTheDrain(what, work, Duration.ofNanos(System.nanoTime() - started), e, held, releaseLater);
                }
                long delay = DELETE_RETRY_BASE_DELAY_MS << (attempt - 1);
                log.info("Retention: {} conflicted with a concurrent write (attempt {}/{}), retrying in {} ms",
                        what, attempt, DELETE_COMMIT_ATTEMPTS, delay);
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    /** Test seam: runs first inside the drain fallback task, once it has started on the drain. */
    private volatile Runnable drainTaskHook;

    void setDrainTaskHook(Runnable hook) {
        this.drainTaskHook = hook;
    }

    /** How long the fallback waits for its turn on the drain before skipping the work for this run. */
    static final Duration DRAIN_START_TIMEOUT = Duration.ofSeconds(60);

    /**
     * Retention's own transaction kept losing commit races to this process's recorders (a topic appended to back to
     * back). Run it once more on the write channel's drain VT, between two batches, where no in-process append can
     * interleave. Bounded: one try per type or topic per run; not started within {@link #DRAIN_START_TIMEOUT}, or the
     * queue full, or a conflict there (another process) → skipped this run, nothing changed. A started task is awaited
     * to its end so the compaction locks outlive it; if that wait is interrupted (shutdown), the locks in {@code held}
     * are released when the task ends instead ({@code releaseLater}).
     */
    private long[] onTheDrain(String what, LakeWork work, Duration stalled, SQLException lastConflict, List<String> held,
                              boolean[] releaseLater) throws SQLException {
        log.info("Retention: {} lost {} commit races over {} ms to concurrent writes; running its scrub + delete once on "
                + "the write channel's drain thread", what, DELETE_COMMIT_ATTEMPTS, stalled.toMillis());
        long[] counts = new long[3];
        // 0 queued, 1 started, 2 given up: an interrupted submit can't tell whether the drain already took the task
        AtomicInteger state = new AtomicInteger();
        CompletableFuture<Void> ran = new CompletableFuture<>();
        DuckLakeWriteChannel.MaintenanceTask<long[]> task;
        try {
            task = writeChannel.submitMaintenance("retention: " + what, conn -> {
                if (!state.compareAndSet(0, 1)) {
                    throw new SQLException("retention gave up waiting for its drain task (" + what + "); not run");
                }
                try {
                    Runnable hook = drainTaskHook;
                    if (hook != null) hook.run();
                    new DuckDbSession(conn).inTransaction("retention on the drain: " + what, tx -> work.run(tx, counts));
                    return counts;
                } finally {
                    ran.complete(null);
                }
            });
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            if (!state.compareAndSet(0, 2)) releaseWhenDone(ran, held, releaseLater);
            lastConflict.addSuppressed(ie);
            throw lastConflict;
        } catch (RuntimeException re) {   // queue full / channel stopped
            lastConflict.addSuppressed(re);
            throw lastConflict;
        }
        try {
            try {
                task.result().get(DRAIN_START_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException te) {
                if (task.cancelIfNotStarted()) {
                    lastConflict.addSuppressed(te);
                    throw lastConflict;
                }
                task.result().get();   // running: a short transaction; keep the locks until it ends
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            if (!task.cancelIfNotStarted() && !state.compareAndSet(0, 2)) releaseWhenDone(ran, held, releaseLater);
            lastConflict.addSuppressed(ie);
            throw lastConflict;
        } catch (ExecutionException ee) {
            if (ee.getCause() instanceof SQLException se) throw se;
            throw new SQLException("retention on the drain failed for " + what, ee.getCause());
        }
        return counts;
    }

    /** The drain task is running: it completes there; keep compaction off its tables until then. */
    private void releaseWhenDone(CompletableFuture<Void> ran, List<String> held, boolean[] releaseLater) {
        releaseLater[0] = true;
        List<String> locks = List.copyOf(held);
        ran.whenComplete((r, t) -> locks.forEach(compactionLocks::releaseExclusive));
    }

    private long logged(String type, List<String> scrubTopics, long[] counts) {
        if (counts[0] > 0 || counts[2] > 0) {
            log.info("Retention: cleared index metadata on {} general row(s) (topics {}) and {} row(s) of other entity "
                    + "types for entity type '{}' rows past its retention", counts[0], scrubTopics, counts[2], type);
        }
        return counts[1];
    }

    /**
     * The scrub of every topic and of the other entity types' rows, then the entity delete, inside the caller's
     * transaction; fills {general rows scrubbed, deleted, other entity rows scrubbed}.
     */
    private static void scrubAndDelete(Connection conn, String type, OffsetDateTime cutoff, List<String> scrubTopics,
                                       Set<String> scrubTypes, long[] counts) throws SQLException {
        String entityTable = "lake.main.entity_" + type;
        counts[0] = 0;
        for (String topic : scrubTopics) counts[0] += scrubTopic(conn, entityTable, topic, cutoff);
        counts[2] = EntityRowsScrub.scrub(conn, type, EntityRowsScrub.Selection.recordedBefore(cutoff), scrubTypes);
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM " + entityTable + " WHERE recorded_at < ?")) {
            ps.setObject(1, cutoff);
            counts[1] = ps.executeUpdate();
        }
    }

    private static long scrubTopic(Connection conn, String entityTable, String topic, OffsetDateTime cutoff)
            throws SQLException {
        OffsetDateTime from;
        OffsetDateTime to;
        try (PreparedStatement ps = conn.prepareStatement("SELECT min(kafka_timestamp), max(kafka_timestamp) FROM "
                + entityTable + " WHERE topic = ? AND recorded_at < ?")) {
            ps.setString(1, topic);
            ps.setObject(2, cutoff);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                from = rs.getObject(1, OffsetDateTime.class);
                to = rs.getObject(2, OffsetDateTime.class);
            }
        }
        if (from == null) return 0;
        try (PreparedStatement ps = conn.prepareStatement("UPDATE lake.main.general_" + SchemaManager.normalize(topic)
                + " g SET metadata = NULL FROM (SELECT DISTINCT kafka_partition, kafka_offset FROM " + entityTable
                + " WHERE topic = ? AND recorded_at < ?) x"
                + " WHERE g.kafka_partition = x.kafka_partition AND g.kafka_offset = x.kafka_offset"
                + " AND g.kafka_timestamp BETWEEN ? AND ? AND g.metadata IS NOT NULL")) {
            ps.setString(1, topic);
            ps.setObject(2, cutoff);
            ps.setObject(3, from);
            ps.setObject(4, to);
            return ps.executeUpdate();
        }
    }

    private long deleteFromKnownEntities(String type, OffsetDateTime cutoff) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM known_entities WHERE entity_type = ? AND last_seen < ?")) {
                ps.setString(1, type);
                ps.setObject(2, cutoff);
                return ps.executeUpdate();
            }
        }
    }

    // =========================================================================
    // ducklake_rewrite_data_files — reclaim tombstoned files after a bulk delete
    // =========================================================================

    private void rewriteGeneralCassette(String topic) {
        rewriteDataFiles("general_" + SchemaManager.normalize(topic), "general cassette topic='" + topic + "'");
    }

    private void rewriteEntityCassette(String type) {
        rewriteDataFiles("entity_" + type, "entity type='" + type + "'");
    }

    private static final int REWRITE_BATCH_RETRY_ATTEMPTS = 3;
    private static final long REWRITE_BATCH_RETRY_BASE_DELAY_MS = 500;

    /**
     * Rewrites Parquet files with a high delete-marker ratio for {@code tableName} via
     * {@code ducklake_rewrite_data_files}, so tombstoned rows are reclaimed from object
     * storage instead of only being logically deleted. Called after a bulk retention delete;
     * partitions the cutoff passed entirely were already retired by the DELETE itself, so this
     * mostly handles the partition the cutoff falls inside.
     *
     * <p>Bounded, retried batches via {@link CompactionService#runInBatches}, for the reason
     * given on {@code CompactionService.doCompactEntityType}. Never throws: a failing batch is
     * logged there and earlier batches' work is kept.
     */
    private void rewriteDataFiles(String tableName, String label) {
        var retention = props.getRetention();
        log.debug("Rewriting delete-heavy files for {} ({})", label, tableName);
        synchronized (lake) {
            CompactionService.FileStats stats = CompactionService.runInBatches("retention rewrite of " + tableName,
                    () -> executeRewriteBatch(tableName, retention.getRewriteDeleteThreshold(),
                            retention.getMaxRewrittenFilesPerBatch()),
                    retention.getMaxBatchesPerRun(), REWRITE_BATCH_RETRY_ATTEMPTS, REWRITE_BATCH_RETRY_BASE_DELAY_MS);
            log.debug("Rewrite complete for {} ({}): files_processed={} files_created={}",
                    label, tableName, stats.filesProcessed(), stats.filesCreated());
        }
    }

    private CompactionService.FileStats executeRewriteBatch(String tableName, double deleteThreshold,
                                                            int batchSize) throws SQLException {
        try (Statement st = lake.createStatement();
             ResultSet rs = st.executeQuery(rewriteSql(tableName, deleteThreshold, batchSize))) {
            CompactionService.FileStats stats = CompactionService.FileStats.EMPTY;
            while (rs.next()) {
                stats = stats.add(new CompactionService.FileStats(
                        rs.getLong("files_processed"), rs.getLong("files_created")));
            }
            return stats;
        } catch (SQLException e) {
            // The connection must not inherit the failure, or its next statement (the retry)
            // fails with "Current transaction is aborted".
            DuckDbSession.rollbackQuietly(lake, "retention: ducklake_rewrite_data_files for " + tableName);
            throw e;
        }
    }

    static String rewriteSql(String tableName, double deleteThreshold, int batchSize) {
        return "CALL ducklake_rewrite_data_files('lake', '" + tableName + "',"
             + " delete_threshold => " + deleteThreshold
             + ", max_compacted_files => " + batchSize + ")";
    }

    // =========================================================================
    // DuckDB helpers
    // =========================================================================

    private void checkpoint() throws SQLException {
        synchronized (lake) {
            // Commit any open transaction from the DELETE statements before checkpointing.
            // CHECKPOINT requires no active transaction; skipping this causes the WAL to
            // grow unbounded in native memory.
            try {
                lake.commit();
            } catch (SQLException e) {
                log.debug("commit before retention CHECKPOINT: {} (may be auto-commit mode)", e.getMessage());
            }
            try (Statement st = lake.createStatement()) {
                st.execute("CHECKPOINT");
                log.debug("Retention checkpoint complete");
            } catch (SQLException e) {
                // In-memory DuckDB (e.g. in tests) does not support CHECKPOINT — safe to ignore.
                log.warn("Retention CHECKPOINT failed ({}); catalog metadata may not be persisted", e.getMessage());
                throw e;
            }
        }
    }

    // =========================================================================
    // retention_history CRUD
    // =========================================================================

    private long insertRunRecord(TriggerSource triggeredBy) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO retention_history
                        (started_at, status, triggered_by,
                         entity_rows_deleted, general_rows_deleted, known_entities_deleted)
                    VALUES (?, 'running', ?, 0, 0, 0)
                    RETURNING id
                    """)) {
                ps.setTimestamp(1, Timestamp.from(Instant.now()));
                ps.setString(2, triggeredBy.getValue());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) return rs.getLong(1);
                    throw new SQLException("INSERT into retention_history returned no generated id");
                }
            }
        }
    }

    private void updateRunRecord(long runId, RunStatus status,
                                  long entityRows, long generalRows, long knownEntitiesRows,
                                  String errorMessage) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    UPDATE retention_history
                    SET completed_at           = ?,
                        status                 = ?,
                        entity_rows_deleted    = ?,
                        general_rows_deleted   = ?,
                        known_entities_deleted = ?,
                        error_message          = ?
                    WHERE id = ?
                    """)) {
                ps.setTimestamp(1, Timestamp.from(Instant.now()));
                ps.setString(2, status.getValue());
                ps.setLong(3, entityRows);
                ps.setLong(4, generalRows);
                ps.setLong(5, knownEntitiesRows);
                ps.setString(6, errorMessage);
                ps.setLong(7, runId);
                ps.executeUpdate();
            }
        }
    }

    private RetentionRun queryLastRun() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("""
                    SELECT id, started_at, completed_at, status, triggered_by,
                           entity_rows_deleted, general_rows_deleted, known_entities_deleted, error_message
                    FROM retention_history
                    ORDER BY started_at DESC LIMIT 1
                    """)) {
                return rs.next() ? mapRun(rs) : null;
            }
        }
    }

    private Instant computeNextScheduledRun() {
        // The retention cron (RetentionScheduler) only exists on nodes with compaction.enabled and
        // the compaction role, in both clustering modes.
        if (!props.compactionScheduled()) return null;
        try {
            CronExpression expr = CronExpression.parse(props.getRetention().getSchedule());
            LocalDateTime next = expr.next(LocalDateTime.now());
            if (next == null) return null;
            return next.atZone(ZoneId.systemDefault()).toInstant();
        } catch (Exception e) {
            log.warn("Cannot parse retention cron '{}' to compute next run: {}",
                    props.getRetention().getSchedule(), e.getMessage());
            return null;
        }
    }

    private static RetentionRun mapRun(ResultSet rs) throws SQLException {
        Timestamp completedTs = rs.getTimestamp("completed_at");
        return new RetentionRun(
                rs.getLong("id"),
                rs.getTimestamp("started_at").toInstant(),
                completedTs != null ? completedTs.toInstant() : null,
                RunStatus.fromValue(rs.getString("status")),
                TriggerSource.fromValue(rs.getString("triggered_by")),
                rs.getLong("entity_rows_deleted"),
                rs.getLong("general_rows_deleted"),
                rs.getLong("known_entities_deleted"),
                rs.getString("error_message")
        );
    }
}
