package com.joxette.reroute;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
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
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** D (spec 11.5 step 1): equal to what a real recorder writes, plus the keptUnmatched / noSource rules of 11.3. */
class DesiredRowsTest {

    static final String TOPIC = "feed";
    static final Instant D0 = Instant.parse("2026-11-01T00:00:00Z");
    static final JsonMapper JSON = JsonMapper.builder().build();

    @TempDir Path dir;
    Connection conn;
    Connection reroute;
    DuckLakeWriteChannel channel;

    @AfterEach
    void tearDown() throws Exception {
        if (channel != null) channel.stop();
        if (reroute != null) reroute.close();
        if (conn != null) conn.close();
    }

    // ------------------------------------------------------------------------------------------------------------
    // Equivalence with ingest
    // ------------------------------------------------------------------------------------------------------------

    static ConsumerRecord<String, byte[]> rec(int partition, long offset, long tsMs, String key, String value,
                                              String... headers) {
        RecordHeaders h = new RecordHeaders();
        for (int i = 0; i < headers.length; i += 2) {
            h.add(new RecordHeader(headers[i], headers[i + 1] == null ? null : headers[i + 1].getBytes(StandardCharsets.UTF_8)));
        }
        return new ConsumerRecord<>(TOPIC, partition, offset, tsMs, TimestampType.CREATE_TIME, -1, -1, key,
                value == null ? null : value.getBytes(StandardCharsets.UTF_8), h, Optional.empty());
    }

    static long ts(int day, long ms) {
        return D0.plus(Duration.ofDays(day)).toEpochMilli() + ms;
    }

    /** Messages that exercise ids from value, key and header, labels, skipped fields, odd keys and binary headers. */
    static List<List<ConsumerRecord<String, byte[]>>> batches() {
        ConsumerRecord<String, byte[]> binary = rec(1, 11, ts(0, 7), "bin", "{\"orderId\":\"o3\",\"status\":\"PAID\"}");
        binary.headers().add("cust", new byte[]{(byte) 0xC3, 0x28});   // not UTF-8: stored and matched as base64
        List<ConsumerRecord<String, byte[]>> first = List.of(
                rec(0, 1, ts(0, 5), "k1", "{\"orderId\":\"o1\",\"customerId\":\"c1\",\"kind\":\"Created\","
                        + "\"status\":\"NEW\",\"amount\":5}", "trace", "t-1"),
                rec(0, 2, ts(0, 5), "é-key\\x41 é", "{\"amount\":\"abc\",\"kind\":\"bad kind!\"}",
                        "h", "v", "h", "w"),
                rec(1, 10, ts(0, 6), null, "{\"nothing\":1}"),
                rec(1, 12, ts(0, 8), "k4", "plain text, not JSON"),
                binary,
                rec(0, 3, ts(1, 1), "k5", "{\"orderId\":\"o5\",\"typed\":true}", "cust", "c9"),
                rec(0, 4, ts(1, 2), "o6", "{\"customerId\":\"c6\",\"status\":{\"x\":1}}", "flag", "y"),
                // null header values (stored as ""): the header matcher falls through to the value matcher, the header
                // literal tagging rule doesn't label, at ingest and on rebuild alike
                rec(1, 14, ts(1, 4), "k8", "{\"orderId\":\"o8\",\"customerId\":\"c8\"}", "cust", null, "flag", null));
        // a redelivered copy of the first message, recorded in a later batch
        List<ConsumerRecord<String, byte[]>> second = List.of(first.getFirst(),
                rec(1, 13, ts(1, 3), "k7", "{\"orderId\":\"o7\",\"amount\":7,\"kind\":\"Shipped\"}"));
        return List.of(first, second);
    }

    MessageRouter configure(String mode, JoxetteProperties props) throws Exception {
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_customer", "VARIANT"));
        }
        ConfigRepository config = new ConfigRepository(conn, props);
        config.upsertTopic(TOPIC, mode, false);
        config.upsertEntityType("order", 8);
        config.upsertEntityType("customer", 4);
        String mapping = mode.equals("both") ? "both" : "entity_only";
        config.upsertSource("order", TOPIC, mapping, List.of(
                new MatcherConfig("OrderTyped", IdSource.VALUE, "$.orderId"),
                new MatcherConfig(null, IdSource.KEY, "$")));
        config.upsertSource("customer", TOPIC, mapping, List.of(
                new MatcherConfig(null, IdSource.HEADER, "cust"),
                new MatcherConfig("CustomerTyped", IdSource.VALUE, "$.customerId")));
        config.insertTaggingRule(TOPIC, new TopicMatcherConfig(TOPIC, null, null, null, LabelFrom.VALUE, IdSource.VALUE,
                "$.kind"), null);
        config.insertTaggingRule(TOPIC, new TopicMatcherConfig(TOPIC, "Typed", IdSource.VALUE, "$.typed"), null);
        config.insertTaggingRule(TOPIC, new TopicMatcherConfig(TOPIC, "Flagged", IdSource.HEADER, "flag"), null);
        new IndexConfigRepository(conn, props).replaceFields(TOPIC, List.of(
                new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING),
                new IndexedFieldConfig("amount", IdSource.VALUE, "$.amount", IndexedFieldType.LONG)));
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
        return new MessageRouter(new ConfigRepository(conn, props), new EntityIdExtractor(), metrics,
                new IndexConfigRepository(conn, props), props);
    }

    @ParameterizedTest(name = "mode {0}")
    @ValueSource(strings = {"general", "both", "entity_only"})
    void desiredMatchesIngest(String mode) throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        JoxetteProperties props = new JoxetteProperties();
        props.getIndex().setEnabled(true);
        MessageRouter router = configure(mode, props);
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
        channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), metrics);
        channel.start();
        ConsumerSettings<String, byte[]> settings = ConsumerSettings.defaults("reroute-test")
                .bootstrapServers("localhost:1")
                .keyDeserializer(new StringDeserializer())
                .valueDeserializer(new ByteArrayDeserializer());
        TopicRecorder recorder = new TopicRecorder(TOPIC, settings, channel, 10, 100, router, null, "latest", metrics);
        for (List<ConsumerRecord<String, byte[]>> batch : batches()) {
            channel.submit(RecorderAccess.buildWriteBatch(recorder, batch));
        }

        // D from the stored rows, under the same rules
        List<String> routed = new ArrayList<>(new java.util.TreeSet<>(router.routedEntityTypes(TOPIC)));
        reroute = ((org.duckdb.DuckDBConnection) conn).duplicate();
        ReroutePlanner planner = new ReroutePlanner(reroute, new JoxetteProperties.Reroute(), dir.resolve("tmp"));
        Instant from = D0;
        Instant to = D0.plus(Duration.ofDays(2));
        List<Segment> segments = mode.equals("entity_only")
                ? planner.segments(TOPIC, routed, from, to, 1_000) : planner.segments(TOPIC, from, to, 1_000);
        List<DesiredRows.DesiredEntityRow> entityRows = new ArrayList<>();
        List<DesiredRows.DesiredGeneralRow> generalRows = new ArrayList<>();
        long kept = 0;
        long noSource = 0;
        for (Segment segment : segments) {
            try (ReroutePlanner.PlanHandle plan = planner.plan(segment, routed, List.of())) {
                ChunkSource source = new ChunkSource(plan);
                Iterator<ReroutePlanner.Chunk> chunks = plan.chunks(3);
                while (chunks.hasNext()) {
                    ChunkSource.ChunkData data = source.load(chunks.next());
                    DesiredRows.Desired d = DesiredRows.compute(router.snapshot(), TOPIC, data.sources(), data.stored());
                    entityRows.addAll(d.entityRows());
                    generalRows.addAll(d.generalRows());
                    kept += d.keptUnmatched();
                    noSource += d.noSource();
                }
            }
        }
        assertThat(kept).isZero();
        assertThat(noSource).isZero();

        // General rows: every column but recorded_at (key, value and headers are never rewritten)
        Set<List<Object>> storedGeneral = new HashSet<>();
        int generalCopies = 0;
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp), message_type,"
                     + " CAST(CAST(metadata AS JSON) AS VARCHAR), ix_stamp FROM lake.main.general_feed")) {
            while (rs.next()) {
                generalCopies++;
                storedGeneral.add(List.of(rs.getInt(1), rs.getLong(2), rs.getLong(3), opt(rs.getString(4)),
                        canonical(rs.getString(5)), opt(rs.getString(6))));
            }
        }
        Set<List<Object>> desiredGeneral = new HashSet<>();
        for (DesiredRows.DesiredGeneralRow g : generalRows) {
            desiredGeneral.add(List.of(g.pos().partition(), g.pos().offset(), g.pos().micros(), opt(g.messageType()),
                    canonical(g.metadataJson()), opt(g.ixStamp())));
        }
        assertThat(desiredGeneral).isEqualTo(storedGeneral);
        assertThat(generalRows).hasSize(storedGeneral.size());

        // Entity rows, per type
        Set<List<Object>> storedEntity = new HashSet<>();
        for (String type : List.of("order", "customer")) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp), entity_id,"
                         + " bucket, message_type, CAST(CAST(metadata AS JSON) AS VARCHAR) FROM lake.main.entity_" + type)) {
                while (rs.next()) {
                    storedEntity.add(List.of(type, rs.getInt(1), rs.getLong(2), rs.getLong(3), rs.getString(4), rs.getInt(5),
                            opt(rs.getString(6)), canonical(rs.getString(7))));
                }
            }
        }
        Set<List<Object>> desiredEntity = new HashSet<>();
        for (DesiredRows.DesiredEntityRow e : entityRows) {
            desiredEntity.add(List.of(e.type(), e.pos().partition(), e.pos().offset(), e.pos().micros(), e.entityId(),
                    e.bucket(), opt(e.messageType()), canonical(e.metadataJson())));
        }
        assertThat(desiredEntity).isEqualTo(storedEntity);
        assertThat(entityRows).hasSize(storedEntity.size());

        // The fixture is not trivial for the mode
        switch (mode) {
            case "general" -> {
                assertThat(generalCopies).isEqualTo(10);   // 9 messages, one redelivered
                assertThat(storedEntity).isEmpty();
            }
            case "both" -> {
                assertThat(generalCopies).isEqualTo(10);
                assertThat(storedEntity).extracting(r -> r.get(4)).contains("o1", "c1", "o3", "wyg=", "c9", "o6", "c6",
                        "c8", "é-key\\x41 \u00e9");
            }
            default -> {
                assertThat(generalCopies).isZero();
                assertThat(storedEntity).extracting(r -> r.get(4)).contains("é-key\\x41 é", "wyg=", "c9", "c8");
            }
        }
        if (!mode.equals("entity_only")) {
            assertThat(storedGeneral).extracting(r -> r.get(5)).contains(Optional.empty());     // a skipped field
            assertThat(storedGeneral).extracting(r -> r.get(3)).contains(Optional.of("Created"), Optional.of("Typed"), Optional.of("Flagged"));
        }
        assertThat(storedEntity.stream().filter(r -> !Optional.empty().equals(r.get(7))).count())
                .isEqualTo(storedEntity.size());   // the index is written on every entity row
    }

    static Optional<String> opt(String s) {
        return Optional.ofNullable(s);
    }

    /** JSON compared as values: numbers by value, null members as absent ({@code from_json} reads absent as NULL). */
    static Optional<Object> canonical(String json) {
        if (json == null) return Optional.empty();
        return Optional.of(normalize(JSON.readValue(json, Object.class)));
    }

    @SuppressWarnings("unchecked")
    static Object normalize(Object v) {
        if (v instanceof Map<?, ?> m) {
            Map<String, Object> out = new TreeMap<>();
            ((Map<String, Object>) m).forEach((k, x) -> {
                if (x != null) out.put(k, normalize(x));
            });
            return out;
        }
        if (v instanceof List<?> l) return l.stream().map(DesiredRowsTest::normalize).toList();
        if (v instanceof Number n) return new BigDecimal(n.toString()).stripTrailingZeros();
        return v;
    }

    // ------------------------------------------------------------------------------------------------------------
    // keptUnmatched and noSource (spec 11.3), on hand-built chunks
    // ------------------------------------------------------------------------------------------------------------

    MessageRouter router(String mode) throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        config.upsertTopic(TOPIC, mode, false);
        config.upsertEntityType("order", 8);
        config.upsertSource("order", TOPIC, mode.equals("both") ? "both" : "entity_only",
                List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
        return new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()));
    }

    static Position at(long offset) {
        return new Position(0, offset, D0.plusMillis(offset));
    }

    static ChunkSource.SourceMessage source(long offset, String value, Instant recordedAt) {
        Position p = at(offset);
        return new ChunkSource.SourceMessage(p, new KafkaMessage(TOPIC, 0, offset, p.kafkaTimestamp().toEpochMilli(), "k",
                value.getBytes(StandardCharsets.UTF_8), List.of()), recordedAt, null, null);
    }

    static StoredRows.StoredEntityRow row(String id, Instant recordedAt) {
        return new StoredRows.StoredEntityRow(id, 0, recordedAt, null, null);
    }

    static StoredRows stored(boolean entityOnly, Map<String, Map<Position, List<StoredRows.StoredEntityRow>>> entity) {
        return new StoredRows(entityOnly, Set.of("order"), Set.of("legacy"), entity, Map.of());
    }

    @Test
    void entityOnlyUnmatchedIsKept() throws Exception {
        MessageRouter router = router("entity_only");
        Instant rec = D0.plusSeconds(60);
        List<ChunkSource.SourceMessage> sources = List.of(
                source(1, "{\"orderId\":\"o1\"}", rec),
                source(2, "{\"other\":1}", rec),    // its only copy would go: kept
                source(3, "{\"other\":1}", rec),    // a copy stays in the extra source type: re-routed away
                source(4, "{\"other\":1}", rec));   // only in the extra source type: nothing to keep
        Map<String, Map<Position, List<StoredRows.StoredEntityRow>>> entity = new LinkedHashMap<>();
        entity.put("order", Map.of(at(1), List.of(row("old1", rec)), at(2), List.of(row("old2", rec)),
                at(3), List.of(row("old3", rec))));
        entity.put("legacy", Map.of(at(3), List.of(row("l3", rec)), at(4), List.of(row("l4", rec))));

        DesiredRows.Desired d = DesiredRows.compute(router.snapshot(), TOPIC, sources, stored(true, entity));

        assertThat(d.kept()).containsExactly(at(2));
        assertThat(d.sourcePositions()).containsExactly(at(1), at(2), at(3), at(4));
        assertThat(d.keptUnmatched()).isEqualTo(1);
        assertThat(d.noSource()).isZero();
        assertThat(d.generalRows()).isEmpty();
        assertThat(d.entityRows()).extracting(DesiredRows.DesiredEntityRow::pos, DesiredRows.DesiredEntityRow::entityId)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(at(1), "o1"));
    }

    @Test
    void noSourceCountsEntityRowsWithoutGeneralRow() throws Exception {
        MessageRouter router = router("both");
        Instant generalRec = D0.plusSeconds(60);
        Instant older = D0.plusSeconds(30);
        List<ChunkSource.SourceMessage> sources = List.of(
                source(1, "{\"orderId\":\"o1\"}", generalRec),
                source(2, "{\"orderId\":\"o2\"}", generalRec));
        Map<String, Map<Position, List<StoredRows.StoredEntityRow>>> entity = new HashMap<>();
        entity.put("order", Map.of(at(1), List.of(row("o1", older)),
                at(3), List.of(row("o3", older), row("o3", generalRec))));   // no general row at 3
        entity.put("legacy", Map.of(at(4), List.of(row("l4", older))));   // read-only type: not counted

        DesiredRows.Desired d = DesiredRows.compute(router.snapshot(), TOPIC, sources, stored(false, entity));

        assertThat(d.noSource()).isEqualTo(2);
        assertThat(d.sourcePositions()).containsExactly(at(1), at(2));   // S is restricted to these: 3 and 4 never touched
        assertThat(d.keptUnmatched()).isZero();
        assertThat(d.generalRows()).extracting(DesiredRows.DesiredGeneralRow::pos).containsExactly(at(1), at(2));
        // recorded_at: the oldest stored entity row at the position, else the general copy's
        assertThat(d.entityRows()).extracting(DesiredRows.DesiredEntityRow::pos, DesiredRows.DesiredEntityRow::recordedAt)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(at(1), older),
                        org.assertj.core.groups.Tuple.tuple(at(2), generalRec));
    }
}
