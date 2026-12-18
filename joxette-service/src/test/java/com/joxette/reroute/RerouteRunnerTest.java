package com.joxette.reroute;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.compaction.CassetteCatalogStats;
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
import org.slf4j.LoggerFactory;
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
    ChunkApply apply;
    KnownEntityDeltas deltas;
    ErasureLedger ledger;
    CassetteLifecycleService lifecycle;
    InFlightBatches inFlight;
    JoxetteMetrics metrics;
    ThresholdCompactionTrigger trigger;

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
        metrics = new JoxetteMetrics(registry);
        metrics.setObservationRegistry(observations);
        router = new MessageRouter(config, new EntityIdExtractor(), metrics, index, props);
        channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), metrics);
        channel.start();
        inFlight = new InFlightBatches();
        ConsumerSettings<String, byte[]> settings = ConsumerSettings.defaults("reroute-test")
                .bootstrapServers("localhost:1")
                .keyDeserializer(new StringDeserializer())
                .valueDeserializer(new ByteArrayDeserializer());
        recorder = new TopicRecorder(TOPIC, settings, channel, 10, 100, router,
                new KnownEntitiesRepository(DSL.using(conn, SQLDialect.DUCKDB)), "latest", metrics, inFlight);
        ledger = new ErasureLedger(conn, props);
        ledger.initialize();
        reroute = ((org.duckdb.DuckDBConnection) conn).duplicate();
        jobs = new RerouteJobRepository(conn);
        locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        lifecycle = new CassetteLifecycleService(conn, props, config, Optional.empty(),
                coordinator, new ObjectMapper(), locks, channel, new EntityIndexScrubService(conn, locks));
        lifecycle.setErasureLedger(ledger);
        tasks = new BackgroundTaskRegistry();
        tasks.start();
        trigger = targets -> {
            compactions.add(List.copyOf(targets));
            return ThresholdCompactionTrigger.Outcome.ACCEPTED;
        };
        newRunner(new ChunkApply(channel, ledger, props));

        recordFixture();
        switchToR2();
    }

    /** A runner applying through {@code chunkApply} (the settings are read per job, so tests may change them first). */
    void newRunner(ChunkApply chunkApply) {
        apply = chunkApply;
        deltas = new KnownEntityDeltas(conn, ledger);
        runner = new LocalRerouteRunner(jobs, router, config, index, new RulesGate(router, inFlight), chunkApply,
                deltas, lifecycle, locks, channel, trigger, tasks, new RerouteMetrics(metrics),
                reroute, props);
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
        return submit(wholeTopic, Set.of("index", "messageTypes"));
    }

    String submit(boolean wholeTopic, Set<String> scope) throws SQLException {
        return submit(wholeTopic, scope, List.of());
    }

    String submit(boolean wholeTopic, Set<String> scope, List<String> sourceTypes) throws SQLException {
        String id = UUID.randomUUID().toString();
        jobs.insert(new RerouteJob(id, TOPIC, wholeTopic ? null : D0, wholeTopic ? null : D0.plus(Duration.ofDays(2)),
                wholeTopic, scope, sourceTypes, RerouteStatus.PENDING, null, Instant.now(), null,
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

    TreeMap<Long, String> perOffset(String sql) throws SQLException {
        TreeMap<Long, String> out = new TreeMap<>();
        synchronized (conn) {
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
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

    /**
     * Review S8: a whole-topic job ends with the per-type rebuild of every routed type, so its chunks write no
     * known_entities deltas (the deltas' {@code beforeWrites} seam never fires); the registry is still right at the end.
     */
    @Test
    void wholeTopicWritesNoPerChunkDeltas() throws Exception {
        AtomicInteger deltaRuns = new AtomicInteger();
        deltas.beforeWrites(deltaRuns::incrementAndGet);

        RerouteJob done = awaitStatus(submit(true), RerouteStatus.SUCCEEDED);

        assertThat(done.progress().chunksDone()).isGreaterThanOrEqualTo(3);
        assertThat(deltaRuns.get()).isZero();
        assertThat(done.knownEntitiesApproximate()).isTrue();
        assertThat(done.knownEntitiesStale()).isFalse();
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id LIKE 'o%'"))
                .isZero();
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id LIKE 'a%'"
                + " AND message_count = 1")).isEqualTo(6);
    }

    /**
     * Review S8: the final rebuild covers the routed types only. An extra source type of a whole-topic
     * {@code entity_only} job ({@code legacy}, no longer routed) is read only: the job changes none of its rows, so it
     * has no deltas to keep, and its registry rows stay as they were. (A change of a type the rebuild skips would go
     * through the deltas: {@code ChunkDiffTest}.)
     */
    @Test
    void wholeTopicLeavesTheRegistryOfReadOnlySourceTypesAlone() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_legacy", "VARIANT"));
            st.execute("INSERT INTO lake.main.entity_legacy SELECT * FROM lake.main.entity_order");
            st.execute("INSERT INTO known_entities (entity_type, entity_id, first_seen, last_seen, message_count, "
                    + "source_topics, last_message_type) SELECT 'legacy', entity_id, min(recorded_at), max(recorded_at), "
                    + "count(*), ['feed'], NULL FROM lake.main.entity_legacy GROUP BY entity_id");
        }
        config.upsertEntityType("legacy", 8);
        config.upsertTopic(TOPIC, "entity_only", false);
        router.reload();
        AtomicInteger deltaRuns = new AtomicInteger();
        deltas.beforeWrites(deltaRuns::incrementAndGet);

        RerouteJob done = awaitStatus(submit(true, Set.of("index", "messageTypes"), List.of("legacy")),
                RerouteStatus.SUCCEEDED);

        assertThat(done.pinnedJson()).contains("\"mode\":\"entity_only\"");
        assertThat(deltaRuns.get()).isZero();
        assertThat(entityIds()).isEqualTo(r2Ids());
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_legacy WHERE topic = 'feed'")).isEqualTo(7);
        assertThat(scalar("SELECT sum(message_count) FROM known_entities WHERE entity_type = 'legacy'"
                + " AND entity_id LIKE 'o%'")).isEqualTo(7);
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id LIKE 'a%'"
                + " AND message_count = 1")).isEqualTo(6);
        assertThat(done.knownEntitiesStale()).isFalse();
    }

    /**
     * Review S8: a whole-topic job's chunks leave their deltas to the final rebuild; cancelled before it, the job reports
     * its known_entities as stale. A cancelled window job wrote its deltas and does not.
     */
    @ParameterizedTest(name = "wholeTopic={0}")
    @CsvSource({"true", "false"})
    void cancelledBeforeTheRebuildIsStaleOnlyForWholeTopic(boolean wholeTopic) throws Exception {
        runner.afterChunk(j -> {
            if (j.progress().chunksDone() == 1) {
                try {
                    jobs.requestCancel(j.id());
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            }
        });

        RerouteJob done = awaitStatus(submit(wholeTopic), RerouteStatus.CANCELLED);

        assertThat(done.progress().chunksDone()).isEqualTo(1);
        assertThat(done.knownEntitiesStale()).isEqualTo(wholeTopic);
    }

    /**
     * Review S8: an INTERRUPTED whole-topic job with applied chunks is persisted stale, so a cancel through the service
     * (INTERRUPTED → CANCELLED without the runner) still reports it.
     */
    @Test
    void interruptedWholeTopicJobStaysStaleWhenCancelledByTheService() throws Exception {
        runner.afterChunk(j -> {
            if (j.progress().chunksDone() == 1) Thread.currentThread().interrupt();
        });
        String id = submit(true);
        assertThat(awaitStatus(id, RerouteStatus.INTERRUPTED).knownEntitiesStale()).isTrue();

        // what RerouteJobService.cancel does for an INTERRUPTED job
        jobs.requestCancel(id);
        assertThat(jobs.transition(id, Set.of(RerouteStatus.INTERRUPTED), RerouteStatus.CANCELLED, Instant.now()))
                .isTrue();

        RerouteJob cancelled = job(id);
        assertThat(cancelled.status()).isEqualTo(RerouteStatus.CANCELLED);
        assertThat(cancelled.knownEntitiesStale()).isTrue();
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
        assertThat(interrupted.knownEntitiesStale()).as("its chunk left its deltas to the rebuild").isTrue();
        assertThat(jobs.markRunningInterrupted()).isZero();   // the next start finds nothing left running

        runner.afterChunk(j -> {});
        assertThat(jobs.transition(id, Set.of(RerouteStatus.INTERRUPTED), RerouteStatus.PENDING, null)).isTrue();
        runner.start(id);
        RerouteJob done = awaitStatus(id, RerouteStatus.SUCCEEDED);

        assertThat(entityIds()).isEqualTo(r2Ids());
        assertThat(done.knownEntitiesStale()).as("the resumed run's rebuild settled it").isFalse();
        // Re-running the finished chunk wrote nothing: across both runs every row was replaced exactly once
        assertThat(List.of(done.counts().entityRowsDeleted(), done.counts().entityRowsInserted()))
                .containsExactly(7L, 6L);
        assertThat(done.startedAt()).isEqualTo(interrupted.startedAt());   // the window's end stays the first claim
        // The resume went on after the last applied position: nothing read or counted twice
        assertThat(interrupted.progress().lastApplied().offset()).isEqualTo(2);
        assertThat(List.of(done.progress().messagesDone(), done.progress().messagesTotal(),
                done.counts().messagesRead())).containsExactly(6L, 6L, 6L);
    }

    /**
     * Spec 11.2: a messageTypes-only job relabels (general rows; entity rows whose unnamed winner is the stored id) and
     * leaves entity ids, metadata and ix_stamp alone. Review S6: the runner uses the stored scope for a whole-topic job
     * too (the service stores {@code [messageTypes]} for a topic without entity rules or indexed fields).
     */
    @ParameterizedTest(name = "wholeTopic={0}")
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void messageTypesOnlyJobLeavesIdsAndMetadata(boolean wholeTopic) throws Exception {
        config.upsertSource("order", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
        config.replaceTaggingRules(TOPIC, List.of(new TopicMatcherConfig(TOPIC, null, null, null, LabelFrom.VALUE,
                IdSource.VALUE, "$.status")), null);
        router.reload();
        String metadata = "SELECT kafka_offset, string_agg(DISTINCT CAST(metadata AS VARCHAR) || '/' || %s)"
                + " FROM lake.main.%s WHERE kafka_offset <= 6 GROUP BY ALL";
        TreeMap<Long, String> generalBefore = perOffset(metadata.formatted("ix_stamp", "general_feed"));
        TreeMap<Long, String> entityBefore = perOffset(metadata.formatted("entity_id", "entity_order"));
        TreeMap<Long, String> idsBefore = entityIds();

        String id = submit(wholeTopic, Set.of("messageTypes"));
        RerouteJob done = awaitStatus(id, RerouteStatus.SUCCEEDED);

        TreeMap<Long, String> relabelled = new TreeMap<>();
        for (long i = 1; i <= 6; i++) relabelled.put(i, "S" + i);
        assertThat(perOffset("SELECT kafka_offset, string_agg(DISTINCT message_type) FROM lake.main.general_feed"
                + " WHERE kafka_offset <= 6 GROUP BY ALL")).isEqualTo(relabelled);
        assertThat(perOffset("SELECT kafka_offset, string_agg(DISTINCT message_type) FROM lake.main.entity_order"
                + " WHERE kafka_offset <= 6 GROUP BY ALL")).isEqualTo(relabelled);
        assertThat(entityIds()).isEqualTo(idsBefore).containsEntry(1L, "o1,o1");
        assertThat(perOffset(metadata.formatted("ix_stamp", "general_feed"))).isEqualTo(generalBefore);
        assertThat(perOffset(metadata.formatted("entity_id", "entity_order"))).isEqualTo(entityBefore);
        assertThat(List.of(done.counts().entityRowsDeleted(), done.counts().entityRowsInserted(),
                done.counts().entityRowsUpdated(), done.counts().generalRowsUpdated())).containsExactly(0L, 0L, 7L, 7L);
    }

    /**
     * The runner's outcome table: an apply that keeps losing a commit conflict, a single message too slow for
     * pause-max, applies that never get on the write channel, and one still running after its cancel (its locks stay
     * held until it ends). Injected through ChunkApply's hook; the drain is blocked for the enqueue failure.
     */
    @ParameterizedTest(name = "{0}")
    @CsvSource({"CONFLICT, INTERRUPTED, max-chunk-attempts", "FLUSH_CONFLICT, INTERRUPTED, max-chunk-attempts",
            "TOO_SLOW, FAILED, chunk-too-slow",
            "ENQUEUE_FAILED, INTERRUPTED, enqueue-failures", "UNFINISHED, INTERRUPTED, apply-unfinished"})
    void applyOutcomes(String injected, RerouteStatus status, String reason) throws Exception {
        JoxetteProperties.Reroute r = props.getReroute();
        r.setMaxChunkAttempts(8);
        r.setMaxEnqueueFailures(3);
        r.setApplyEndWait(Duration.ofMillis(300));
        ChunkApply chunkApply = new ChunkApply(channel, ledger, java.time.Clock.systemUTC(), Duration.ofMillis(500),
                r.getApplyEndWait());
        newRunner(chunkApply);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        AtomicInteger applies = new AtomicInteger();
        switch (injected) {
            case "CONFLICT" -> chunkApply.afterChangeCheck((c, w) -> {
                applies.incrementAndGet();
                throw new SQLException("TransactionContext Error: Transaction conflict: injected");
            });
            case "FLUSH_CONFLICT" -> chunkApply.afterChangeCheck((c, w) -> {   // review S1: retried as a conflict
                applies.incrementAndGet();
                throw new SQLException("IO Error: Cannot open file \"" + dir.resolve("files/main/entity_order/"
                        + "ducklake-0193-delete.parquet") + "\": No such file or directory");
            });
            case "TOO_SLOW" -> {
                r.setPauseMax(Duration.ofMillis(20));
                chunkApply.afterChangeCheck((c, w) -> {
                    applies.incrementAndGet();
                    Thread.sleep(60);   // past the budget, before the watchdog: the apply gives up by itself
                });
            }
            case "ENQUEUE_FAILED" -> channel.submitMaintenance("blocks the drain", c -> {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            });
            case "UNFINISHED" -> {
                r.setPauseMax(Duration.ofMillis(20));
                chunkApply.afterChangeCheck((c, w) -> {
                    applies.incrementAndGet();
                    release.await();   // not a statement: the watchdog's cancel can't stop it
                });
            }
            default -> throw new IllegalArgumentException(injected);
        }
        RerouteJob done;
        try {
            String id = submit(false);
            done = awaitStatus(id, status);
            assertThat(done.error().reason()).isEqualTo(reason);
            // review S2: an apply still running when the job ended may commit later without its deltas
            assertThat(done.knownEntitiesStale()).isEqualTo(injected.equals("UNFINISHED"));
            if (injected.equals("UNFINISHED")) {
                assertThat(locks.listActiveLocks()).isNotEmpty();
            } else {
                assertThat(locks.listActiveLocks()).isEmpty();
            }
        } finally {
            release.countDown();
        }
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(locks.listActiveLocks()).isEmpty());
        assertThat(entityIds().get(1L)).isEqualTo("o1,o1");   // nothing was applied
        switch (injected) {
            case "CONFLICT", "FLUSH_CONFLICT" -> {
                assertThat(done.counts().conflictRetries()).isEqualTo(8);
                assertThat(applies.get()).isEqualTo(8);
            }
            case "TOO_SLOW" -> assertThat(applies.get()).isEqualTo(2);   // 2 messages, then 1
            case "ENQUEUE_FAILED" -> assertThat(done.counts().pauseFailures()).isEqualTo(3);
            default -> assertThat(applies.get()).isEqualTo(1);
        }
    }

    /**
     * Review M1: a GDPR delete of an id the first chunk just inserted runs after the chunk released its locks and
     * before its known_entities deltas (the deltas' {@code beforeWrites} seam). The deltas' upsert would register the
     * erased id again; the ledger check at their end removes it, so the id has neither rows nor a registry row.
     */
    @Test
    void anErasureBetweenTheApplyAndTheDeltasLeavesNoRegistryRow() throws Exception {
        AtomicInteger erasures = new AtomicInteger();
        deltas.beforeWrites(() -> {
            if (erasures.getAndIncrement() > 0) return;
            try {
                lifecycle.deleteEntityFromCassette("order", "a1");
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });

        RerouteJob done = awaitStatus(submit(false), RerouteStatus.SUCCEEDED);

        assertThat(erasures.get()).isGreaterThanOrEqualTo(1);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'a1'")).isZero();
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id = 'a1'"))
                .isZero();
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = 'order' AND entity_id = 'a2'"))
                .isEqualTo(1);
        assertThat(done.knownEntitiesStale()).isFalse();
        TreeMap<Long, String> expected = r2Ids();
        expected.remove(1L);
        assertThat(entityIds()).isEqualTo(expected);
    }

    /** Spec 11.5: conflicts back off 1x, 2x, 4x, 8x, 16x conflict-backoff, then the chunk is halved. */
    @Test
    void conflictsBackOffThenHalveTheChunk() throws Exception {
        List<Long> at = new CopyOnWriteArrayList<>();
        apply.afterChangeCheck((c, w) -> {
            at.add(System.nanoTime());
            if (at.size() <= 6) throw new SQLException("TransactionContext Error: Transaction conflict: injected");
        });
        List<RerouteProgress.Chunk> chunks = new CopyOnWriteArrayList<>();
        runner.afterChunk(j -> chunks.add(j.progress().currentChunk()));

        RerouteJob done = awaitStatus(submit(false), RerouteStatus.SUCCEEDED);

        long backoff = props.getReroute().getConflictBackoff().toNanos();
        for (int i = 1; i <= 5; i++) {
            assertThat(at.get(i) - at.get(i - 1)).as("gap after conflict %d", i)
                    .isGreaterThanOrEqualTo(backoff << (i - 1));
        }
        RerouteProgress.Chunk first = chunks.getFirst();
        assertThat(first.from()).isEqualTo(first.to()).isEqualTo(fixtureTs(1));   // halved to one message
        assertThat(done.counts().conflictRetries()).isEqualTo(6);
        assertThat(entityIds()).isEqualTo(r2Ids());
    }

    /** Spec 11.12: a cancel that arrives after the last chunk (during the known_entities rebuild) changes nothing. */
    @Test
    void cancelAfterTheLastChunkStillSucceeds() throws Exception {
        runner.afterChunk(j -> {
            if (j.progress().messagesDone() == 6) {
                try {
                    jobs.requestCancel(j.id());
                    jobs.transition(j.id(), Set.of(RerouteStatus.RUNNING), RerouteStatus.CANCELLING, null);
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        RerouteJob done = awaitStatus(submit(true), RerouteStatus.SUCCEEDED);

        assertThat(done.cancelRequested()).isTrue();
        assertThat(entityIds()).isEqualTo(r2Ids());
    }

    /**
     * A running job the service moved to CANCELLING stays CANCELLING through the runner's progress writes. The status
     * is set after chunk 1 and the cancel flag only after chunk 2, so chunk 2's progress write runs in between.
     */
    @Test
    void cancellingIsKeptUntilTheRunnerEndsTheJob() throws Exception {
        List<RerouteStatus> seen = new CopyOnWriteArrayList<>();
        runner.afterChunk(j -> {
            try {
                if (j.progress().chunksDone() == 1) {
                    jobs.transition(j.id(), Set.of(RerouteStatus.RUNNING), RerouteStatus.CANCELLING, null);
                } else if (j.progress().chunksDone() == 2) {
                    seen.add(job(j.id()).status());
                    jobs.requestCancel(j.id());
                }
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
        RerouteJob done = awaitStatus(submit(false), RerouteStatus.CANCELLED);

        assertThat(seen).containsExactly(RerouteStatus.CANCELLING);
        assertThat(done.progress().chunksDone()).isEqualTo(2);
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

    // ------------------------------------------------------------------------------------------------------------
    // Review S7: the job flushes its own tables on the write channel
    // ------------------------------------------------------------------------------------------------------------

    long inlined(String table) {
        synchronized (conn) {
            return CassetteCatalogStats.inlinedRowCount(conn, table);
        }
    }

    void setInliningRowLimit(int rows) throws SQLException {
        synchronized (conn) {
            try (Statement st = conn.createStatement()) {
                st.execute("CALL lake.set_option('data_inlining_row_limit', " + rows + ")");
            }
        }
    }

    double flushPauses() {
        var timer = registry.find("joxette.reroute.pause").tags("topic", TOPIC, "phase", "flush").timer();
        return timer == null ? 0 : timer.count();
    }

    static ListAppender<ILoggingEvent> jobFlushLog() {
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("com.joxette.reroute.JobFlush");
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        return appender;
    }

    static void detach(ListAppender<ILoggingEvent> appender) {
        ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger("com.joxette.reroute.JobFlush"))
                .detachAppender(appender);
    }

    static List<String> warnings(ListAppender<ILoggingEvent> appender) {
        return appender.list.stream().filter(e -> e.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage).toList();
    }

    /** Chunks of 12 messages each write more than {@code flush-rows} (10) rows per table: flushed after every chunk. */
    @Test
    void flushesTheJobsTablesWhenTheyPassFlushRows() throws Exception {
        setInliningRowLimit(2000);   // the chunks' inserts stay inlined, as in production
        // 30 more messages recorded under R1, then R2 again
        config.upsertSource("order", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
        router.reload();
        List<ConsumerRecord<String, byte[]>> more = new ArrayList<>();
        for (int i = 10; i < 40; i++) more.add(rec(i, D0.plusMillis(i), "o" + i, "a" + i));
        record(more);
        switchToR2();
        props.getReroute().setChunkMessages(12);
        props.getReroute().setFlushRows(10);
        AtomicReference<Double> pausesAtChunk2 = new AtomicReference<>();
        AtomicInteger flushRounds = new AtomicInteger();
        AtomicInteger flushRoundsAtChunk2 = new AtomicInteger();
        runner.timings((phase, nanos) -> {
            if (phase == RerouteTimings.Phase.FLUSH) flushRounds.incrementAndGet();
        });
        runner.afterChunk(j -> {
            if (j.progress().chunksDone() == 2) {
                pausesAtChunk2.set(flushPauses());
                flushRoundsAtChunk2.set(flushRounds.get());
            }
        });
        assertThat(inlined("entity_order")).isPositive();
        ListAppender<ILoggingEvent> log = jobFlushLog();
        ch.qos.logback.classic.Logger jobFlushLogger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("com.joxette.reroute.JobFlush");
        Level level = jobFlushLogger.getLevel();
        jobFlushLogger.setLevel(Level.DEBUG);

        RerouteJob done;
        try {
            done = awaitStatus(submit(true), RerouteStatus.SUCCEEDED);
        } finally {
            jobFlushLogger.setLevel(level);
            detach(log);
        }

        // spec 2026-12-15 §4: each flush line says how many data files had pending deletes (read before the pause);
        // its time runs from before queueing, so it says the queue wait is included (review M3)
        assertThat(log.list).extracting(ILoggingEvent::getFormattedMessage)
                .filteredOn(m -> m.contains("flushed") && m.contains("inlined rows of"))
                .isNotEmpty()
                .allSatisfy(m -> assertThat(m).containsPattern("\\(\\d+ data files had pending deletes\\)")
                        .containsPattern("in \\d+ ms, queue wait included")
                        .doesNotContain("with recording paused for"));
        assertThat(done.progress().chunksDone()).isGreaterThanOrEqualTo(3);
        // flushed after the first chunk already: both tables, each as its own pause (gap, locks, task)
        assertThat(pausesAtChunk2.get()).isGreaterThanOrEqualTo(2.0);
        assertThat(flushRoundsAtChunk2.get()).isEqualTo(pausesAtChunk2.get().intValue());
        assertThat(flushPauses()).isGreaterThanOrEqualTo(1.0);
        assertThat(inlined("entity_order")).isZero();
        assertThat(inlined("general_feed")).isZero();
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'a%'")).isEqualTo(36);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'o%'")).isZero();
    }

    /** A recorder appends to the general table throughout: the flushes run on the drain, so none loses a conflict. */
    @Test
    void flushesSucceedWhileARecorderWritesTheGeneralTable() throws Exception {
        setInliningRowLimit(2000);
        props.getReroute().setFlushRows(3);
        AtomicInteger stop = new AtomicInteger();
        AtomicInteger recorded = new AtomicInteger();
        Thread live = Thread.ofVirtual().start(() -> {
            for (long i = 1000; stop.get() == 0; i++) {
                // no altId: R2 routes no entity, so only the general table is written
                String value = "{\"kind\":\"Live\",\"status\":\"L\"}";
                try {
                    record(List.of(new ConsumerRecord<>(TOPIC, 0, i, Instant.now().plus(Duration.ofDays(1)).toEpochMilli(),
                            TimestampType.CREATE_TIME, -1, -1, "k" + i, value.getBytes(StandardCharsets.UTF_8),
                            new RecordHeaders(), Optional.empty())));
                    recorded.incrementAndGet();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        ListAppender<ILoggingEvent> log = jobFlushLog();
        try {
            RerouteJob done = awaitStatus(submit(true), RerouteStatus.SUCCEEDED);
            stop.set(1);
            live.join();

            assertThat(done.progress().chunksDone()).isGreaterThanOrEqualTo(3);
            assertThat(recorded.get()).isPositive();
            assertThat(flushPauses()).isGreaterThanOrEqualTo(1.0);
            assertThat(warnings(log)).isEmpty();
            assertThat(inlined("entity_order")).isZero();
            assertThat(entityIds()).isEqualTo(r2Ids());
        } finally {
            stop.set(1);
            detach(log);
        }
    }

    /** A held lock outlasting {@code lock-wait} skips the flush: the job succeeds and the rows stay inlined. */
    @Test
    void aFlushThatCannotTakeItsLocksIsSkipped() throws Exception {
        setInliningRowLimit(2000);
        props.getReroute().setLockWait(Duration.ofMillis(300));
        AtomicInteger held = new AtomicInteger();
        runner.afterChunk(j -> {
            // after the last chunk (offset 6), before the segment-end flush
            if (j.progress().lastApplied().offset() == 6 && held.get() == 0) {
                try {
                    assertThat(locks.tryAcquireExclusive("entity:order")).isTrue();
                    held.set(1);
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        ListAppender<ILoggingEvent> log = jobFlushLog();
        try {
            RerouteJob done = awaitStatus(submit(true), RerouteStatus.SUCCEEDED);

            assertThat(held.get()).isEqualTo(1);
            assertThat(done.error()).isNull();
            assertThat(inlined("entity_order")).isPositive();
            assertThat(warnings(log)).anyMatch(m -> m.contains("lock"));
            assertThat(flushPauses()).isZero();
            assertThat(entityIds()).isEqualTo(r2Ids());
        } finally {
            if (held.get() == 1) locks.releaseExclusive("entity:order");
            detach(log);
        }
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

        runner.recoverInterrupted();   // at bean creation, before requests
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
        assertThat(ChunkSizer.next(current, Duration.ofMillis(elapsedMs), Duration.ZERO, Duration.ofMillis(budgetMs), cap))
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
