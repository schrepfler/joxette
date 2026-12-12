package com.joxette.reroute;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.ThresholdCompactionTrigger;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.erasure.ErasureLedger;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.InFlightBatches;
import com.joxette.recording.RecorderAccess;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.recording.TopicRecorder;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.observation.tck.TestObservationRegistryAssert;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The runner on a real lake with the real write channel and a recorder (spec 11.5, delta 5.2–5.5): a "both" topic
 * {@code feed} routed to {@code order} by {@code $.orderId} (R1) is rebuilt under {@code $.altId} (R2).
 */
class RerouteRunnerTest {

    static final String TOPIC = "feed";
    static final Instant D0 = Instant.parse("2026-11-01T00:00:00Z");
    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

    @TempDir Path dir;
    Connection conn;
    Connection reroute;
    DuckLakeWriteChannel channel;
    MessageRouter router;
    ConfigRepository config;
    IndexConfigRepository index;
    TopicRecorder recorder;
    RerouteJobRepository jobs;
    CompactionLockManager locks;
    BackgroundTaskRegistry tasks;
    SimpleMeterRegistry registry;
    TestObservationRegistry observations;
    JoxetteProperties props;
    final List<List<String>> compactions = new CopyOnWriteArrayList<>();
    LocalRerouteRunner runner;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
        }
        props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        props.getIndex().setEnabled(true);
        props.getSecurity().setErasureLedgerKey(K1);
        JoxetteProperties.Reroute r = props.getReroute();
        r.setChunkMessages(2);                     // 3+ chunks per segment on the 6-message fixture
        r.setPauseMax(Duration.ofSeconds(30));     // never too slow here
        r.setPauseMinGap(Duration.ofMillis(5));
        r.setPollInterval(Duration.ofMillis(20));
        r.setConflictBackoff(Duration.ofMillis(5));
        r.setConfigSyncTimeout(Duration.ofSeconds(20));
        r.setLockWait(Duration.ofSeconds(30));
        r.setApplyEndWait(Duration.ofSeconds(30));

        config = new ConfigRepository(conn, props);
        config.upsertTopic(TOPIC, "both", false);
        config.upsertEntityType("order", 8);
        config.upsertSource("order", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
        config.insertTaggingRule(TOPIC, new TopicMatcherConfig(TOPIC, null, null, null, LabelFrom.VALUE, IdSource.VALUE,
                "$.kind"), null);
        index = new IndexConfigRepository(conn, props);
        index.replaceFields(TOPIC, List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status",
                IndexedFieldType.STRING)));

        registry = new SimpleMeterRegistry();
        observations = TestObservationRegistry.create();
        JoxetteMetrics metrics = new JoxetteMetrics(registry);
        metrics.setObservationRegistry(observations);
        router = new MessageRouter(config, new EntityIdExtractor(), metrics, index, props);
        channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), metrics);
        channel.start();
        InFlightBatches inFlight = new InFlightBatches();
        ConsumerSettings<String, byte[]> settings = ConsumerSettings.defaults("reroute-test")
                .bootstrapServers("localhost:1")
                .keyDeserializer(new StringDeserializer())
                .valueDeserializer(new ByteArrayDeserializer());
        recorder = new TopicRecorder(TOPIC, settings, channel, 10, 100, router,
                new KnownEntitiesRepository(DSL.using(conn, SQLDialect.DUCKDB)), "latest", metrics, inFlight);
        ErasureLedger ledger = new ErasureLedger(conn, props);
        ledger.initialize();
        reroute = ((org.duckdb.DuckDBConnection) conn).duplicate();
        jobs = new RerouteJobRepository(conn);
        locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        CassetteLifecycleService lifecycle = new CassetteLifecycleService(conn, props, config, Optional.empty(),
                coordinator, new ObjectMapper(), locks, channel, new EntityIndexScrubService(conn, locks));
        lifecycle.setErasureLedger(ledger);
        tasks = new BackgroundTaskRegistry();
        tasks.start();
        ThresholdCompactionTrigger trigger = targets -> {
            compactions.add(List.copyOf(targets));
            return ThresholdCompactionTrigger.Outcome.ACCEPTED;
        };
        runner = new LocalRerouteRunner(jobs, router, config, index, new RulesGate(router, inFlight),
                new ChunkApply(channel, ledger, props), new KnownEntityDeltas(conn), lifecycle, locks, channel,
                trigger, tasks, new RerouteMetrics(metrics), reroute, props);

        recordFixture();
        switchToR2();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (tasks != null) tasks.stop();
        if (channel != null) channel.stop();
        if (reroute != null) reroute.close();
        if (conn != null) conn.close();
    }

    // ------------------------------------------------------------------------------------------------------------
    // Fixture: o1..o6 under R1 ($.orderId), a1..a6 under R2 ($.altId); offsets 1-3 on day 0, 4-6 on day 1;
    // offset 1 recorded twice (4 rows on day 0, 3 on day 1)
    // ------------------------------------------------------------------------------------------------------------

    static ConsumerRecord<String, byte[]> rec(long offset, Instant ts, String orderId, String altId) {
        String value = "{\"orderId\":\"" + orderId + "\",\"altId\":\"" + altId + "\",\"kind\":\""
                + (offset % 2 == 0 ? "Paid" : "Created") + "\",\"status\":\"S" + offset + "\"}";
        return new ConsumerRecord<>(TOPIC, 0, offset, ts.toEpochMilli(), TimestampType.CREATE_TIME, -1, -1,
                "k" + offset, value.getBytes(StandardCharsets.UTF_8), new RecordHeaders(), Optional.empty());
    }

    static Instant fixtureTs(long offset) {
        return D0.plus(Duration.ofDays(offset <= 3 ? 0 : 1)).plusMillis(offset);
    }

    void recordFixture() throws Exception {
        List<ConsumerRecord<String, byte[]>> batch = new ArrayList<>();
        for (int i = 1; i <= 6; i++) batch.add(rec(i, fixtureTs(i), "o" + i, "a" + i));
        record(batch);
        record(List.of(batch.getFirst()));   // a redelivered copy
    }

    void record(List<ConsumerRecord<String, byte[]>> batch) throws Exception {
        RecorderAccess.submitWriteBatch(recorder, RecorderAccess.buildWriteBatch(recorder, batch));
    }

    void switchToR2() throws Exception {
        config.upsertSource("order", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.altId")));
        router.reload();
    }

    String submit(boolean wholeTopic) throws SQLException {
        String id = UUID.randomUUID().toString();
        jobs.insert(new RerouteJob(id, TOPIC, wholeTopic ? null : D0, wholeTopic ? null : D0.plus(Duration.ofDays(2)),
                wholeTopic, Set.of("index", "messageTypes"), List.of(), RerouteStatus.PENDING, null, Instant.now(), null,
                null, null, RerouteProgress.initial(), RerouteCounts.zero(), false, false, true, false, null));
        runner.start(id);
        return id;
    }

    RerouteJob job(String id) throws SQLException {
        return jobs.find(id).orElseThrow();
    }

    RerouteJob awaitStatus(String id, RerouteStatus status) {
        AtomicReference<RerouteJob> out = new AtomicReference<>();
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            RerouteJob j = job(id);
            assertThat(j.status()).isEqualTo(status);
            out.set(j);
        });
        return out.get();
    }

    TreeMap<Long, String> entityIds() throws SQLException {
        TreeMap<Long, String> out = new TreeMap<>();
        synchronized (conn) {
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(
                    "SELECT kafka_offset, string_agg(entity_id, ',' ORDER BY entity_id) FROM lake.main.entity_order"
                            + " WHERE kafka_offset <= 6 GROUP BY ALL")) {
                while (rs.next()) out.put(rs.getLong(1), rs.getString(2));
            }
        }
        return out;
    }

    long scalar(String sql) throws SQLException {
        synchronized (conn) {
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    static TreeMap<Long, String> r2Ids() {
        TreeMap<Long, String> m = new TreeMap<>();
        for (long i = 1; i <= 6; i++) m.put(i, "a" + i);
        return m;
    }

    // ------------------------------------------------------------------------------------------------------------

    @Test
    void wholeTopicSucceeds() throws Exception {
        // Recording goes on during the job; these messages' timestamps are after the claim time, outside the window
        AtomicInteger recorded = new AtomicInteger();
        Thread live = Thread.ofVirtual().start(() -> {
            for (int i = 0; i < 5; i++) {
                try {
                    record(List.of(rec(100 + i, Instant.now().plus(Duration.ofDays(1)), "n" + i, "n" + i)));
                    recorded.incrementAndGet();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        });

        String id = submit(true);
        RerouteJob done = awaitStatus(id, RerouteStatus.SUCCEEDED);
        live.join();

        assertThat(entityIds()).isEqualTo(r2Ids());
        assertThat(done.finishedAt()).isNotNull();
        assertThat(done.startedAt()).isNotNull();
        assertThat(done.pinnedJson()).contains("\"mode\":\"both\"");
        assertThat(done.error()).isNull();
        RerouteCounts c = done.counts();
        assertThat(List.of(c.messagesRead(), c.entityRowsDeleted(), c.entityRowsInserted()))
                .containsExactly(6L, 7L, 6L);
        assertThat(done.progress().messagesDone()).isEqualTo(6);
        assertThat(done.progress().chunksDone()).isGreaterThanOrEqualTo(3);
        assertThat(done.knownEntitiesApproximate()).isTrue();   // the per-type rebuild always is
        assertThat(done.knownEntitiesStale()).isFalse();

        // known_entities rebuilt for the routed type: R2 ids once each, R1 ids gone, live ids kept
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id LIKE 'o%'"))
                .isZero();
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id LIKE 'a%'"
                + " AND message_count = 1")).isEqualTo(6);
        assertThat(recorded.get()).isEqualTo(5);
        assertThat(scalar("SELECT count(*) FROM lake.main.general_feed WHERE kafka_offset >= 100")).isEqualTo(5);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'n%'")).isEqualTo(5);

        // Metrics and the span
        assertThat(registry.get("joxette.reroute.rows").tags("topic", TOPIC, "outcome", "inserted").counter().count())
                .isEqualTo(6.0);
        assertThat(registry.get("joxette.reroute.rows").tags("topic", TOPIC, "outcome", "deleted").counter().count())
                .isEqualTo(7.0);
        assertThat(registry.get("joxette.reroute.chunk").tags("topic", TOPIC).timer().count()).isGreaterThanOrEqualTo(3);
        assertThat(registry.get("joxette.reroute.pause").tags("topic", TOPIC, "phase", "apply").timer().count())
                .isGreaterThanOrEqualTo(3);
        assertThat(registry.get("joxette.reroute.active").gauge().value()).isZero();
        TestObservationRegistryAssert.assertThat(observations)
                .hasObservationWithNameEqualTo("joxette.reroute").that()
                .hasBeenStopped()
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("joxette.run.id", id)
                .hasHighCardinalityKeyValue("entity_rows_inserted", "6");
    }

    @Test
    void cancelBetweenChunks() throws Exception {
        String[] id = new String[1];
        runner.afterChunk(j -> {
            if (j.progress().chunksDone() == 1) {
                try {
                    jobs.requestCancel(j.id());
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        id[0] = submit(false);
        RerouteJob done = awaitStatus(id[0], RerouteStatus.CANCELLED);

        assertThat(done.progress().chunksDone()).isEqualTo(1);
        assertThat(done.finishedAt()).isNotNull();
        // The first chunk (offsets 1-2) was rebuilt, the rest still has R1's ids
        TreeMap<Long, String> ids = entityIds();
        assertThat(ids.get(1L)).isEqualTo("a1");
        assertThat(ids.get(2L)).isEqualTo("a2");
        assertThat(ids.get(5L)).isEqualTo("o5");
        assertThat(compactions).isEmpty();
    }

    @Test
    void restartThenResumeIsIdempotent() throws Exception {
        // A shutdown interrupts the job's thread after its first chunk
        runner.afterChunk(j -> {
            if (j.progress().chunksDone() == 1) Thread.currentThread().interrupt();
        });
        String id = submit(true);
        RerouteJob interrupted = awaitStatus(id, RerouteStatus.INTERRUPTED);
        assertThat(interrupted.progress().chunksDone()).isEqualTo(1);
        assertThat(jobs.markRunningInterrupted()).isZero();   // the next start finds nothing left running

        runner.afterChunk(j -> {});
        assertThat(jobs.transition(id, Set.of(RerouteStatus.INTERRUPTED), RerouteStatus.PENDING, null)).isTrue();
        runner.start(id);
        RerouteJob done = awaitStatus(id, RerouteStatus.SUCCEEDED);

        assertThat(entityIds()).isEqualTo(r2Ids());
        // Re-running the finished chunk wrote nothing: across both runs every row was replaced exactly once
        assertThat(List.of(done.counts().entityRowsDeleted(), done.counts().entityRowsInserted()))
                .containsExactly(7L, 6L);
        assertThat(done.startedAt()).isEqualTo(interrupted.startedAt());   // the window's end stays the first claim
    }

    @Test
    void saveDuringJobSupersedes() throws Exception {
        runner.afterChunk(j -> {
            if (j.progress().chunksDone() == 1) {
                try {   // R3: a third path
                    config.upsertSource("order", TOPIC, "both",
                            List.of(new MatcherConfig(null, IdSource.VALUE, "$.status")));
                    router.reload();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        String id = submit(true);
        RerouteJob done = awaitStatus(id, RerouteStatus.SUPERSEDED);

        assertThat(done.error().reason()).isEqualTo("superseded-rules");
        assertThat(done.progress().chunksDone()).isEqualTo(1);
        TreeMap<Long, String> ids = entityIds();
        assertThat(ids.get(1L)).isEqualTo("a1");   // finished chunk: the pinned rules' (R2) output
        assertThat(ids.get(2L)).isEqualTo("a2");
        assertThat(ids.get(3L)).isEqualTo("o3");   // the rest untouched
        assertThat(ids.get(6L)).isEqualTo("o6");
    }

    @Test
    void lockBusyWaitsThenProceeds() throws Exception {
        assertThat(locks.tryAcquireExclusive("entity:order")).isTrue();
        String id = submit(true);
        awaitStatus(id, RerouteStatus.WAITING_LOCK);
        assertThat(entityIds().get(1L)).isEqualTo("o1,o1");

        locks.releaseExclusive("entity:order");
        awaitStatus(id, RerouteStatus.SUCCEEDED);
        assertThat(entityIds()).isEqualTo(r2Ids());
        assertThat(locks.listActiveLocks()).isEmpty();
    }

    @Test
    void sinkDegradedWaits() throws Exception {
        setSinkState("DEGRADED");
        String id = submit(true);
        awaitStatus(id, RerouteStatus.WAITING_SINK);
        assertThat(entityIds().get(1L)).isEqualTo("o1,o1");

        channel.resetSinkState();
        awaitStatus(id, RerouteStatus.SUCCEEDED);
        assertThat(entityIds()).isEqualTo(r2Ids());
    }

    @Test
    void compactionRequestedPerSegment() throws Exception {
        props.getReroute().setMaxWindowMessages(5);   // day 0 (4 rows) and day 1 (3 rows): two segments
        String id = submit(true);
        RerouteJob done = awaitStatus(id, RerouteStatus.SUCCEEDED);

        assertThat(done.progress().segment().count()).isEqualTo(2);
        assertThat(compactions).containsExactly(List.of("order", "general:" + TOPIC), List.of("order", "general:" + TOPIC));
        assertThat(entityIds()).isEqualTo(r2Ids());
    }

    @Test
    void missingTableFails() throws Exception {
        config.upsertEntityType("payment", 4);
        config.upsertSource("payment", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
        router.reload();
        String id = submit(true);
        RerouteJob done = awaitStatus(id, RerouteStatus.FAILED);

        assertThat(done.error().reason()).isEqualTo("missing-table");
        assertThat(entityIds().get(1L)).isEqualTo("o1,o1");
    }

    @Test
    void pendingJobCancelledBeforeClaimNeverStarts() throws Exception {
        String id = UUID.randomUUID().toString();
        jobs.insert(new RerouteJob(id, TOPIC, null, null, true, Set.of("messageTypes"), List.of(),
                RerouteStatus.PENDING, null, Instant.now(), null, null, null, RerouteProgress.initial(),
                RerouteCounts.zero(), false, false, true, false, null));
        jobs.requestCancel(id);   // the service's cancel, its status transition not yet made
        runner.start(id);
        RerouteJob done = awaitStatus(id, RerouteStatus.CANCELLED);

        assertThat(done.startedAt()).isNull();
        assertThat(entityIds().get(1L)).isEqualTo("o1,o1");
    }

    @Test
    void startupInterruptsRunningJobsAndStartsPendingOnes() throws Exception {
        jobs.insert(new RerouteJob("left-running", "other", null, null, true, Set.of("messageTypes"), List.of(),
                RerouteStatus.RUNNING, "old-node", Instant.now(), Instant.now(), null, null, RerouteProgress.initial(),
                RerouteCounts.zero(), false, false, true, false, null));
        String pending = UUID.randomUUID().toString();
        jobs.insert(new RerouteJob(pending, TOPIC, null, null, true, Set.of("index", "messageTypes"), List.of(),
                RerouteStatus.PENDING, null, Instant.now(), null, null, null, RerouteProgress.initial(),
                RerouteCounts.zero(), false, false, true, false, null));

        runner.onApplicationReady();

        assertThat(job("left-running").status()).isEqualTo(RerouteStatus.INTERRUPTED);
        awaitStatus(pending, RerouteStatus.SUCCEEDED);
        assertThat(entityIds()).isEqualTo(r2Ids());
    }

    @Test
    void startWhileShuttingDownLeavesNoPendingJob() throws Exception {
        tasks.stop();
        String id = submit(true);

        RerouteJob j = job(id);
        assertThat(j.status()).isEqualTo(RerouteStatus.INTERRUPTED);
        assertThat(j.error().reason()).isEqualTo("runner-unavailable");
    }

    @Test
    void cleanupDeletesTerminalJobsOlderThanHistoryDays() throws Exception {
        props.getReroute().setHistoryDays(1);
        Instant old = Instant.now().minus(Duration.ofDays(2));
        for (RerouteStatus s : List.of(RerouteStatus.SUCCEEDED, RerouteStatus.INTERRUPTED)) {
            jobs.insert(new RerouteJob("old-" + s, TOPIC, null, null, true, Set.of("messageTypes"), List.of(), s, null,
                    old, old, old, null, RerouteProgress.initial(), RerouteCounts.zero(), false, false, true, false,
                    null));
        }
        new RerouteCleanup(jobs, props).cleanup();

        assertThat(jobs.find("old-SUCCEEDED")).isEmpty();
        assertThat(jobs.find("old-INTERRUPTED")).isPresent();
    }

    /** Chunks are resized after each apply toward half the budget, at most doubling, within [1, cap]. */
    @ParameterizedTest
    @CsvSource({
            // current, elapsed ms, budget ms, cap, next
            "2000,  1000, 2000, 50000, 2000",
            "2000,  2000, 2000, 50000, 1000",
            "2000,   500, 2000, 50000, 4000",
            "2000,     1, 2000, 50000, 4000",
            "2000,     0, 2000, 50000, 4000",
            "40000,  100, 2000, 50000, 50000",
            "2000,  4000, 2000, 50000, 500",
            "1,     5000, 2000, 50000, 1",
            "3000,   600, 2000,  2500, 2500",
    })
    void chunkResizesTowardHalfBudget(int current, long elapsedMs, long budgetMs, int cap, int next) {
        assertThat(ChunkSizer.next(current, Duration.ofMillis(elapsedMs), Duration.ofMillis(budgetMs), cap))
                .isEqualTo(next);
    }

    @Test
    void chunkSizeStartsAt2000CappedByChunkMessages() {
        assertThat(ChunkSizer.initial(50_000)).isEqualTo(2_000);
        assertThat(ChunkSizer.initial(2)).isEqualTo(2);
    }

    // ------------------------------------------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    void setSinkState(String state) throws Exception {
        Field field = DuckLakeWriteChannel.class.getDeclaredField("sinkState");
        field.setAccessible(true);
        Class<?> enumType = Class.forName(DuckLakeWriteChannel.class.getName() + "$SinkState");
        Object value = Enum.valueOf(enumType.asSubclass(Enum.class), state);
        ((AtomicReference<Object>) field.get(channel)).set(value);
    }
}
