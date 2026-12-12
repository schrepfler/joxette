package com.joxette.reroute;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.erasure.ErasureLedger;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.RecorderAccess;
import com.joxette.recording.TopicRecorder;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.replay.MessageRouter;
import com.joxette.reroute.ChunkApply.ApplyOutcome;
import com.joxette.support.DuckDBTestSupport;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The apply as one write-channel maintenance task on a real lake (spec 11.5 step 4, delta 5.3). */
class ChunkApplyTest {

    static final String TOPIC = "feed";
    static final Instant D0 = Instant.parse("2026-11-01T00:00:00Z");
    /** Ledger keys: the current one and a retired one (bytes 1..32 and 33..64). */
    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    static final String K0 = "k0:ISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0A=";

    @TempDir Path dir;
    Connection conn;
    Connection reroute;
    DuckLakeWriteChannel channel;
    MessageRouter router;
    ConfigRepository config;
    TopicRecorder recorder;
    ErasureLedger ledger;
    SimpleMeterRegistry registry;

    @AfterEach
    void tearDown() throws Exception {
        if (channel != null) channel.stop();
        if (reroute != null) reroute.close();
        if (conn != null) conn.close();
    }

    // ------------------------------------------------------------------------------------------------------------
    // Fixture: a "both" topic routed to "order" by $.orderId (R1); R2 routes by $.altId
    // ------------------------------------------------------------------------------------------------------------

    void start() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
        }
        JoxetteProperties props = new JoxetteProperties();
        props.getIndex().setEnabled(true);
        props.getSecurity().setErasureLedgerKey(K1);
        props.getSecurity().setErasureLedgerPreviousKeys(List.of(K0));
        config = new ConfigRepository(conn, props);
        config.upsertTopic(TOPIC, "both", false);
        config.upsertEntityType("order", 8);
        config.upsertSource("order", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
        config.insertTaggingRule(TOPIC, new TopicMatcherConfig(TOPIC, null, null, null, LabelFrom.VALUE, IdSource.VALUE,
                "$.kind"), null);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        index.replaceFields(TOPIC, List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status",
                IndexedFieldType.STRING)));
        registry = new SimpleMeterRegistry();
        JoxetteMetrics metrics = new JoxetteMetrics(registry);
        router = new MessageRouter(config, new EntityIdExtractor(), metrics, index, props);
        channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), metrics);
        channel.start();
        ConsumerSettings<String, byte[]> settings = ConsumerSettings.defaults("reroute-test")
                .bootstrapServers("localhost:1")
                .keyDeserializer(new StringDeserializer())
                .valueDeserializer(new ByteArrayDeserializer());
        recorder = new TopicRecorder(TOPIC, settings, channel, 10, 100, router,
                new KnownEntitiesRepository(DSL.using(conn, SQLDialect.DUCKDB)), "latest", metrics);
        ledger = new ErasureLedger(conn, props);
        ledger.initialize();
        reroute = ((org.duckdb.DuckDBConnection) conn).duplicate();
    }

    static ConsumerRecord<String, byte[]> rec(long offset, String orderId, String altId, String kind) {
        String value = "{\"orderId\":\"" + orderId + "\",\"altId\":\"" + altId + "\",\"kind\":\"" + kind
                + "\",\"status\":\"S" + offset + "\"}";
        return new ConsumerRecord<>(TOPIC, 0, offset, D0.toEpochMilli() + offset, TimestampType.CREATE_TIME, -1, -1,
                "k" + offset, value.getBytes(StandardCharsets.UTF_8), new RecordHeaders(), Optional.empty());
    }

    /** Six messages o1..o6 (R1 ids), a1..a6 (R2 ids), one recorded twice. */
    void recordFixture() throws Exception {
        List<ConsumerRecord<String, byte[]>> batch = new ArrayList<>();
        for (int i = 1; i <= 6; i++) batch.add(rec(i, "o" + i, "a" + i, i % 2 == 0 ? "Paid" : "Created"));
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

    record Planned(ChunkApply.Input input, ReroutePlanner.Chunk chunk) {}

    /** Plans the fixture's window and computes D for its one chunk under the router's current rules. */
    Planned plan() throws Exception {
        return plan(RerouteScope.BOTH);
    }

    Planned plan(RerouteScope scope) throws Exception {
        ReroutePlanner planner = new ReroutePlanner(reroute, new JoxetteProperties.Reroute(), dir.resolve("tmp"));
        List<Segment> segments = planner.segments(TOPIC, D0, D0.plus(Duration.ofDays(1)), 1_000);
        assertThat(segments).hasSize(1);
        try (ReroutePlanner.PlanHandle plan = planner.plan(segments.getFirst(), List.of("order"), List.of())) {
            ReroutePlanner.Chunk chunk = plan.chunks(1_000).next();
            ChunkSource.ChunkData data = new ChunkSource(plan).load(chunk);
            MessageRouter.RoutingSnapshot snapshot = router.snapshot();
            DesiredRows.Desired desired = DesiredRows.compute(snapshot, TOPIC, data.sources(), data.stored(), scope);
            return new Planned(new ChunkApply.Input(TOPIC, desired, data.stored(), data.sources(), snapshot.plan(TOPIC),
                    router.indexEnabled(), plan.planSnapshot(), scope), chunk);
        }
    }

    ChunkApply chunkApply() {
        return new ChunkApply(channel, ledger, Clock.systemUTC(), Duration.ofSeconds(1), Duration.ofSeconds(30));
    }

    // ------------------------------------------------------------------------------------------------------------

    @Test
    void appliesDiff() throws Exception {
        start();
        recordFixture();
        Map<Long, String> recordedAt = query("SELECT kafka_offset, min(recorded_at)::VARCHAR FROM lake.main.entity_order"
                + " GROUP BY ALL ORDER BY 1");
        switchToR2();
        JoxetteProperties retired = new JoxetteProperties();
        retired.getSecurity().setErasureLedgerKey(K0);
        new ErasureLedger(conn, retired).recordErasure("order", "a2");   // under the now-retired key
        Planned p = plan();

        ApplyOutcome outcome = chunkApply().apply(p.input(), p.chunk(), Duration.ofSeconds(30));

        assertThat(outcome).isInstanceOf(ApplyOutcome.Applied.class);
        ApplyOutcome.Applied applied = (ApplyOutcome.Applied) outcome;
        assertThat(applied.snapshotAfter()).isEqualTo(scalar("SELECT id FROM lake.current_snapshot()"));
        ChunkDiff.Counts n = applied.changes().counts();
        assertThat(List.of(n.entityRowsDeleted(), n.entityRowsInserted(), n.skippedErased(), n.generalRowsUpdated()))
                .containsExactly(7L, 5L, 1L, 7L);   // o1 twice; a2 erased; every general copy has new metadata
        Map<String, Long> deltas = new TreeMap<>();
        applied.changes().deltas().forEach((k, v) -> deltas.put(k.entityId(), v));
        assertThat(deltas).containsEntry("o1", -2L).containsEntry("o2", -1L).containsEntry("a1", 1L)
                .doesNotContainKey("a2").hasSize(11);

        // Entity rows: R2's ids, original recorded_at kept, a2 never re-created
        assertThat(query("SELECT kafka_offset, entity_id FROM lake.main.entity_order ORDER BY 1"))
                .isEqualTo(Map.of(1L, "a1", 3L, "a3", 4L, "a4", 5L, "a5", 6L, "a6"));
        Map<Long, String> after = query("SELECT kafka_offset, min(recorded_at)::VARCHAR FROM lake.main.entity_order"
                + " GROUP BY ALL ORDER BY 1");
        after.forEach((offset, rec) -> assertThat(rec).isEqualTo(recordedAt.get(offset)));
        assertThat(query("SELECT kafka_offset, message_type FROM lake.main.entity_order ORDER BY 1"))
                .containsEntry(1L, "Created").containsEntry(4L, "Paid");
        // General rows: new metadata naming R2's ids, NULL (and no ix_stamp) where the id is erased
        assertThat(query("SELECT kafka_offset, coalesce(json_extract_string(CAST(metadata AS JSON), '$.entities.order'),"
                + " 'NULL') || '/' || coalesce(ix_stamp, 'NULL') FROM lake.main.general_feed ORDER BY 1"))
                .containsEntry(1L, "a1/" + router.snapshot().plan(TOPIC).stamp())
                .containsEntry(2L, "NULL/NULL")
                .containsEntry(6L, "a6/" + router.snapshot().plan(TOPIC).stamp());
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE json_extract_string(CAST(metadata AS JSON),"
                + " '$.entities.order') = entity_id")).isEqualTo(5);

        // A chunk applied again against its own result writes nothing
        long snapshot = scalar("SELECT max(snapshot_id) FROM lake.snapshots()");
        Planned again = plan();
        ApplyOutcome repeat = chunkApply().apply(again.input(), again.chunk(), Duration.ofSeconds(30));
        assertThat(((ApplyOutcome.Applied) repeat).changes().isEmpty()).isTrue();
        assertThat(scalar("SELECT max(snapshot_id) FROM lake.snapshots()")).isEqualTo(snapshot);
    }

    /**
     * Spec 11.2 on a real lake: ids move to R2 (an unnamed matcher) and the tagging rule now labels by {@code $.status}.
     * index rewrites ids and metadata but keeps every stored label; messageTypes relabels only (R2's winners aren't the
     * stored ids, so entity rows keep theirs); both does everything.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.CsvSource({
            "index,        a1:Created, a4:Paid,  Created, a1",
            "messageTypes, o1:Created, o4:Paid,  S1,      o1",
            "both,         a1:S1,      a4:S4,    S1,      a1"})
    void scope(String scopeName, String entity1, String entity4, String general1, String metadataId1)
            throws Exception {
        start();
        recordFixture();
        switchToR2();
        config.replaceTaggingRules(TOPIC, List.of(new TopicMatcherConfig(TOPIC, null, null, null, LabelFrom.VALUE,
                IdSource.VALUE, "$.status")), null);
        router.reload();
        RerouteScope scope = scopeName.equals("both") ? RerouteScope.BOTH : RerouteScope.of(java.util.Set.of(scopeName));
        String oldStamp = query("SELECT kafka_offset, ix_stamp FROM lake.main.general_feed WHERE kafka_offset = 1")
                .values().iterator().next();
        Planned p = plan(scope);

        ApplyOutcome outcome = chunkApply().apply(p.input(), p.chunk(), Duration.ofSeconds(30));

        assertThat(outcome).isInstanceOf(ApplyOutcome.Applied.class);
        Map<Long, String> entities = query("SELECT kafka_offset, string_agg(DISTINCT entity_id || ':' || message_type)"
                + " FROM lake.main.entity_order GROUP BY ALL");
        assertThat(entities).containsEntry(1L, entity1).containsEntry(4L, entity4).hasSize(6);
        assertThat(query("SELECT kafka_offset, string_agg(DISTINCT message_type) FROM lake.main.general_feed GROUP BY ALL"))
                .containsEntry(1L, general1);
        Map<Long, String> metadata = query("SELECT kafka_offset, string_agg(DISTINCT json_extract_string("
                + "CAST(metadata AS JSON), '$.entities.order') || '/' || ix_stamp) FROM lake.main.general_feed GROUP BY ALL");
        String stamp = scope.index() ? router.snapshot().plan(TOPIC).stamp() : oldStamp;
        assertThat(metadata).containsEntry(1L, metadataId1 + "/" + stamp);
        if (!scope.index()) {   // entity rows keep their metadata too
            assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE json_extract_string("
                    + "CAST(metadata AS JSON), '$.entities.order') = entity_id")).isEqualTo(7);
        }
    }

    /** Spec 11.8: rows retention would delete, or recorded before the type's last truncation, are not re-created. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"expired", "truncated"})
    void skippedRowsAreNotWritten(String reason) throws Exception {
        start();
        recordFixture();
        switchToR2();
        Clock clock = Clock.systemUTC();
        if (reason.equals("expired")) {
            try (Statement st = conn.createStatement()) {
                st.execute("UPDATE entity_type_configs SET retention_days = 5 WHERE entity_type = 'order'");
            }
            clock = Clock.offset(clock, Duration.ofDays(6));   // every row is older than the cutoff then
        } else {
            assertThat(ledger.recordTruncation("order", Instant.now().plusSeconds(1))).isEqualTo(1);
        }
        Planned p = plan();

        ApplyOutcome outcome = new ChunkApply(channel, ledger, clock, Duration.ofSeconds(1), Duration.ofSeconds(30))
                .apply(p.input(), p.chunk(), Duration.ofSeconds(30));

        ChunkDiff.Counts n = ((ApplyOutcome.Applied) outcome).changes().counts();
        assertThat(reason.equals("expired") ? n.skippedExpired() : n.skippedTruncated()).isEqualTo(6);
        assertThat(n.entityRowsInserted()).isZero();
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'a%'")).isZero();
        assertThat(scalar("SELECT count(*) FROM lake.main.general_feed WHERE metadata IS NOT NULL OR ix_stamp IS NOT NULL"))
                .isZero();
    }

    /**
     * Review Focus 1: rows recorded under R and rebuilt under R give a zero diff, and the apply commits nothing: no new
     * DuckLake snapshot at all, and the tables' data and delete file counts are unchanged.
     */
    @Test
    void noOpRebuildWritesNothing() throws Exception {
        start();
        recordFixture();
        DuckDBTestSupport.flushInlinedData(conn);   // the rows live in Parquet files
        long snapshot = scalar("SELECT max(snapshot_id) FROM lake.snapshots()");
        Map<Long, String> files = fileCounts();
        Planned p = plan();

        ApplyOutcome outcome = chunkApply().apply(p.input(), p.chunk(), Duration.ofSeconds(30));

        ApplyOutcome.Applied applied = (ApplyOutcome.Applied) outcome;
        assertThat(applied.changes().isEmpty()).isTrue();
        assertThat(applied.changes().deltas()).isEmpty();
        assertThat(applied.changes().counts()).isEqualTo(ChunkDiff.Counts.ZERO);
        assertThat(applied.snapshotAfter()).isEqualTo(snapshot);
        assertThat(scalar("SELECT max(snapshot_id) FROM lake.snapshots()")).isEqualTo(snapshot);
        assertThat(fileCounts()).isEqualTo(files);
    }

    @Test
    void tooSlowRollsBack() throws Exception {
        start();
        recordFixture();
        switchToR2();
        long snapshot = scalar("SELECT max(snapshot_id) FROM lake.snapshots()");
        Planned p = plan();

        ApplyOutcome outcome = chunkApply().apply(p.input(), p.chunk(), Duration.ofMillis(1));

        assertThat(outcome).isEqualTo(new ApplyOutcome.TooSlow(false));
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'a%'")).isZero();
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'o%'")).isEqualTo(7);
        assertThat(scalar("SELECT max(snapshot_id) FROM lake.snapshots()")).isEqualTo(snapshot);
    }

    /**
     * A rollback that can't be confirmed fails the task (never a success-shaped outcome), so the maintenance task's own
     * rollback runs: the drain connection ends in autocommit with no open transaction, the apply's writes are gone and
     * the next recorder batch commits on its own.
     */
    @Test
    void rollbackFailureFailsTheTaskAndLeavesNoOpenTransaction() throws Exception {
        start();
        recordFixture();
        switchToR2();
        long snapshot = scalar("SELECT max(snapshot_id) FROM lake.snapshots()");
        Planned p = plan();
        ChunkApply apply = chunkApply();
        apply.rollbackAction(c -> {
            throw new SQLException("rollback refused (test)");
        });

        // TooSlow after BEGIN and the reads: its rollback is refused, the transaction stays open
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> apply.apply(p.input(), p.chunk(), Duration.ofMillis(1)))
                .isInstanceOf(ChunkApply.RollbackFailed.class)
                .hasMessageContaining("could not roll back");

        Boolean clean = channel.submitMaintenance("probe", c -> {
            boolean autoCommit = c.getAutoCommit();
            try (Statement st = c.createStatement()) {
                st.execute("BEGIN TRANSACTION");   // fails when a transaction is still open
                st.execute("ROLLBACK");
            }
            return autoCommit;
        }).result().get(10, TimeUnit.SECONDS);
        assertThat(clean).isTrue();
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'o%'")).isEqualTo(7);
        assertThat(scalar("SELECT max(snapshot_id) FROM lake.snapshots()")).isEqualTo(snapshot);
        record(List.of(rec(60, "o60", "a60", "Created")));
        assertThat(scalar("SELECT count(*) FROM lake.main.general_feed WHERE kafka_offset = 60")).isEqualTo(1);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'a60'")).isEqualTo(1);
    }

    @Test
    void watchdogCancelsLongStatement() throws Exception {
        start();
        recordFixture();
        switchToR2();
        long snapshot = scalar("SELECT max(snapshot_id) FROM lake.snapshots()");
        Planned p = plan();
        ChunkApply apply = chunkApply();
        apply.afterChangeCheck((c, watched) -> watched.execute("SELECT max(hash(range)) FROM range(1000000000000000)"));

        long started = System.nanoTime();
        ApplyOutcome outcome = apply.apply(p.input(), p.chunk(), Duration.ofMillis(200));

        assertThat(outcome).isEqualTo(new ApplyOutcome.TooSlow(true));
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(20));
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'o%'")).isEqualTo(7);
        assertThat(scalar("SELECT max(snapshot_id) FROM lake.snapshots()")).isEqualTo(snapshot);
        // The drain connection is still usable...
        Integer answer = channel.submitMaintenance("probe", c -> {
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT 42")) {
                rs.next();
                return rs.getInt(1);
            }
        }).result().get(10, TimeUnit.SECONDS);
        assertThat(answer).isEqualTo(42);
        // ...and the next recorder batch commits
        record(List.of(rec(50, "o50", "a50", "Created")));
        assertThat(scalar("SELECT count(*) FROM lake.main.general_feed WHERE kafka_offset = 50")).isEqualTo(1);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'a50'")).isEqualTo(1);
        // ...and a chunk applies on it afterwards
        Planned again = plan();
        apply.afterChangeCheck(null);
        assertThat(apply.apply(again.input(), again.chunk(), Duration.ofSeconds(30)))
                .isInstanceOf(ApplyOutcome.Applied.class);
    }

    /**
     * Review S3: the watchdog never cancels COMMIT. The task is held just before its COMMIT (after it marked itself
     * ending) until the watchdog has asked to cancel; the cancel is too late to land, COMMIT runs and the chunk is
     * applied.
     */
    @Test
    void watchdogNeverCancelsTheCommit() throws Exception {
        start();
        recordFixture();
        switchToR2();
        long snapshot = scalar("SELECT max(snapshot_id) FROM lake.snapshots()");
        Planned p = plan();
        ChunkApply apply = new ChunkApply(channel, ledger, Clock.systemUTC(), Duration.ofMillis(50),
                Duration.ofSeconds(30));
        AtomicLong cancelsSeen = new AtomicLong();
        apply.beforeCommit(run -> {
            await().atMost(Duration.ofSeconds(20)).until(() -> run.cancelCalls.get() > 0);
            cancelsSeen.set(run.cancelCalls.get());
            assertThat(run.cancelRequested).isFalse();
        });

        ApplyOutcome outcome = apply.apply(p.input(), p.chunk(), Duration.ofSeconds(3));

        assertThat(cancelsSeen.get()).isPositive();
        assertThat(outcome).isInstanceOf(ApplyOutcome.Applied.class);
        assertThat(((ApplyOutcome.Applied) outcome).snapshotAfter()).isEqualTo(snapshot + 1);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'o%'")).isZero();
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'a%'")).isEqualTo(6);
    }

    /**
     * Review Focus 2: a recorder submits batches while the apply task runs. They wait behind it (no batch commits between
     * the task's BEGIN and its COMMIT), no commit conflicts, and every batch and its known_entities upsert lands after.
     */
    @Test
    void recorderDuringApplyLosesNothing() throws Exception {
        start();
        recordFixture();
        switchToR2();
        Planned p = plan();
        CountDownLatch taskRunning = new CountDownLatch(1);
        AtomicLong snapshotAtBegin = new AtomicLong(-1);
        AtomicReference<Throwable> recorderFailure = new AtomicReference<>();
        Thread recorderThread = Thread.ofVirtual().start(() -> {
            try {
                taskRunning.await();
                for (int i = 0; i < 5; i++) record(List.of(rec(100 + i, "x" + i, "n" + i, "Created")));
            } catch (Throwable t) {
                recorderFailure.set(t);
            }
        });
        ChunkApply apply = chunkApply();
        apply.afterChangeCheck((c, watched) -> {
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT id FROM lake.current_snapshot()")) {
                rs.next();
                snapshotAtBegin.set(rs.getLong(1));
            }
            taskRunning.countDown();
            await().atMost(Duration.ofSeconds(10))
                    .until(() -> registry.get("joxette.write.channel.depth").gauge().value() >= 1);
        });

        ApplyOutcome outcome = apply.apply(p.input(), p.chunk(), Duration.ofSeconds(30));
        recorderThread.join(Duration.ofSeconds(30));

        assertThat(recorderFailure.get()).isNull();
        assertThat(outcome).isInstanceOf(ApplyOutcome.Applied.class);
        assertThat(((ApplyOutcome.Applied) outcome).snapshotAfter()).isEqualTo(snapshotAtBegin.get() + 1);
        assertThat(scalar("SELECT count(*) FROM lake.main.general_feed WHERE kafka_offset >= 100")).isEqualTo(5);
        assertThat(query("SELECT kafka_offset, entity_id FROM lake.main.entity_order ORDER BY 1"))
                .containsEntry(1L, "a1").containsEntry(100L, "n0").containsEntry(104L, "n4").hasSize(11);
        assertThat(query("SELECT entity_id, message_count::VARCHAR FROM known_entities WHERE entity_id LIKE 'n%'"))
                .isEqualTo(Map.of("n0", "1", "n1", "1", "n2", "1", "n3", "1", "n4", "1"));
        assertThat(scalar("SELECT count(*) FROM lake.snapshots() WHERE snapshot_id > " + snapshotAtBegin.get()))
                .isGreaterThanOrEqualTo(6);   // the apply, then the five recorder batches
    }

    // ------------------------------------------------------------------------------------------------------------

    /** Data and delete file counts per table, from DuckLake's catalog. */
    Map<Long, String> fileCounts() throws SQLException {
        return query("SELECT table_id, table_name || ' ' || file_count || ' ' || delete_file_count"
                + " FROM ducklake_table_info('lake') ORDER BY 1");
    }

    long scalar(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    <K> Map<K, String> query(String sql) throws SQLException {
        Map<K, String> out = new LinkedHashMap<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                @SuppressWarnings("unchecked")
                K key = (K) rs.getObject(1);
                out.put(key, rs.getString(2));
            }
        }
        return out;
    }
}
