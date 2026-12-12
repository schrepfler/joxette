package com.joxette.timeline;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.RetentionService;
import com.joxette.compaction.TriggerSource;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Spec 8.3: on a topics source, entity filters and {@code find=entity:} on index-read types read {@code metadata.entities}
 * in arm I and keep today's bucket-pruned probes (correlated to the arm's table and literal topic) in arm F. Without an
 * active read every statement is byte for byte today's; with one the results are the same while the general rows'
 * {@code metadata.entities} agree with the entity tables.
 */
class StreamSqlIndexEntityTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-07T11:00:00Z");
    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String S1 = "00000000000000b1";
    static final IndexRead READ = new IndexRead(List.of(S1), Map.of(), List.of("order"), false, false);
    static final List<StreamSql.EntityTypeBuckets> ROUTED = List.of(new StreamSql.EntityTypeBuckets("order", 256));

    Connection conn;
    Connection retentionConn;
    DuckLakeWriteChannel writeChannel;
    final StreamSql sql = new StreamSql();
    final ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of("orders.events", false))
            .withFilterBuckets(Map.of("order", 256));

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "orders.events");
        DuckDBTestSupport.variantMetadata(conn, "lake.main.general_orders_events");
        DuckDBTestSupport.createEntityTable(conn, "order");
        message(1, "o-1", true, true);     // indexed, entity row too
        message(2, "o-2", false, true);    // not indexed: the probe decides
        message(3, null, true, false);     // indexed, routed nowhere
        message(4, null, false, false);    // not indexed, routed nowhere
    }

    @AfterEach
    void tearDown() throws Exception {
        if (writeChannel != null) writeChannel.stop();
        if (retentionConn != null) retentionConn.close();
        conn.close();
    }

    void message(long offset, String orderId, boolean indexed, boolean entityRow) throws Exception {
        String metadata = !indexed ? null : "{\"entities\":{" + (orderId == null ? "" : "\"order\":\"" + orderId + "\"")
                + "},\"stamp\":\"" + S1 + "\"}";
        DuckDBTestSupport.insertIndexedRow(conn, "orders.events", 0, offset, T0.plusSeconds(offset), "k" + offset,
                "{\"n\":" + offset + "}", null, null, metadata, SCHEMA);
        if (entityRow) {
            DuckDBTestSupport.insertEntityRow(conn, "order", orderId, MessageRouter.computeBucket("order", orderId, 256),
                    null, "orders.events", 0, offset, T0.plusSeconds(offset), T0.plusSeconds(offset), "k" + offset,
                    ("{\"n\":" + offset + "}").getBytes());
        }
    }

    List<Map<String, Object>> run(SqlQuery q) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                List<Map<String, Object>> out = new ArrayList<>();
                while (rs.next()) {
                    Map<String, Object> r = new LinkedHashMap<>();
                    for (int i = 1; i <= md.getColumnCount(); i++) r.put(md.getColumnLabel(i), normalize(rs.getObject(i)));
                    out.add(r);
                }
                return out;
            }
        }
    }

    private static Object normalize(Object v) throws Exception {
        if (v instanceof byte[] b) return HexFormat.of().formatHex(b);
        if (v instanceof Array a) return Arrays.deepToString((Object[]) a.getArray());
        return v;
    }

    static StreamQuery q(String filter) {
        return StreamQuery.of("orders.events", null, null, "partition", null, new String[]{filter}, null, T0, T1);
    }

    // ------------------------------------------------------------------ the brief's cases

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"only:entity:order:o-1", "only:entity:order:o-2", "hide:entity:order:o-1",
            "hide:entity:order:o-2", "only:entity:order:(none)"})
    void entityFilters_giveTodaysResults(String filter) throws Exception {
        StreamQuery query = q(filter);
        assertThat(run(sql.density(src, query, 60, T0, T1, READ))).isEqualTo(run(sql.density(src, query, 60, T0, T1)));
        assertThat(run(sql.events(src, query, null, 10, null, List.of(), false, READ)))
                .isEqualTo(run(sql.events(src, query, null, 10, null, List.of(), false)));
    }

    @ParameterizedTest(name = "find {0}")
    @ValueSource(strings = {"o-1", "o-2", "o-3"})
    void findEntity_givesTodaysResults(String id) throws Exception {
        StreamQuery query = StreamQuery.of("orders.events", null, null, "partition", null, null, null, T0, T1);
        StreamFind find = StreamFind.parse("entity:" + id);
        assertThat(run(sql.events(src, query, null, 10, find, ROUTED, false, READ)))
                .isEqualTo(run(sql.events(src, query, null, 10, find, ROUTED, false)));
    }

    @Test
    void armI_trustsTheIndex_withoutProbingTheEntityTable() throws Exception {
        message(5, "o-9", true, false);   // indexed id, no entity row: only the index knows it
        StreamQuery query = q("only:entity:order:o-9");

        assertThat(run(sql.events(src, query, null, 10, null, List.of(), false, READ))).extracting(r -> r.get("kafka_offset"))
                .containsExactly(5L);
        assertThat(run(sql.events(src, query, null, 10, null, List.of(), false))).isEmpty();
        assertThat(sql.density(src, query, 60, T0, T1, READ).sql())
                .contains("CAST(metadata.entities.order AS VARCHAR) = CAST(? AS VARCHAR)")
                .contains("x.topic = CAST(? AS VARCHAR) AND x.kafka_partition = g.kafka_partition");
    }

    @Test
    void findEntity_armI_trustsTheIndex_armF_probes() throws Exception {
        message(5, "o-9", true, false);   // only the index knows it
        message(6, "o-9", false, true);   // only the entity table knows it
        StreamQuery query = StreamQuery.of("orders.events", null, null, "partition", null, null, null, T0, T1);
        StreamFind find = StreamFind.parse("entity:o-9");

        assertThat(run(sql.events(src, query, null, 10, find, ROUTED, false, READ))).extracting(r -> r.get("kafka_offset"))
                .containsExactly(5L, 6L);
        assertThat(run(sql.events(src, query, null, 10, find, ROUTED, false))).extracting(r -> r.get("kafka_offset"))
                .containsExactly(6L);
        SqlQuery text = sql.events(src, query, null, 10, find, ROUTED, false, READ);
        assertThat(text.sql()).contains("(CAST(metadata.entities.order AS VARCHAR) = CAST(? AS VARCHAR))")
                .contains("(CAST(? AS VARCHAR), g.kafka_partition, g.kafka_offset) IN (SELECT topic, kafka_partition, kafka_offset"
                        + " FROM lake.main.entity_order WHERE bucket = CAST(? AS INTEGER)");
    }

    // ------------------------------------------------------------------ byte for byte without an active read

    /**
     * Digests (SHA-256 of the SQL, a NUL, then the parameter list's toString) of entity-filter and find=entity statements,
     * captured from StreamSql at 552b9d5, before entity filters moved into the arms. The events digests are the late-fetch
     * statements (the earlier ones are reproduced by {@link StreamSql#withWideEvents()}).
     */
    static final Map<String, String> GOLDEN = Map.ofEntries(
            Map.entry("density only ids OR, two types AND, hide, json", "057f45da96a7f7dc62f0f7d1b34d8766fe8ef585314f7bd3ad1470ed5138c2cc"),
            Map.entry("density only (none)", "b1a9bb2c957c5bcf8e9539099127a65cfd1a229a5eeaca86838c285d72034b53"),
            Map.entry("density only (none) or id, hide on top", "e5d05efb5905556def244ebc1ff7c49977e6204752e026df89ee76a28c8e10c2"),
            Map.entry("events filters, entity find, cursor", "71e82ff911f06b162f9c8756ce50b70fea7d88ca2b690fca47e45e87a047e526"),
            Map.entry("events entity find only", "a40b220d932f2bd089c10079612985e718bc4f404c96c52a5695fdb5705d0420"),
            Map.entry("events entity find, dims, raw", "953b05a2df3910382c83994a206abd75d0051b4fc108e4b109b9a51d2f6a0b33"),
            Map.entry("values entity filters", "c9f94c992f9c5a12bc313c17a5660f803721cacf5d433e8f58cac6935eabb44b"),
            Map.entry("values (none) and hide", "703d66aa34d59fcdce84232569aad5e6751e21969c8cbe0ea8dffa95de913e09"));

    static Map<String, SqlQuery> goldenStatements(IndexRead index) {
        StreamSql sql = new StreamSql();
        ResolvedSource topics = ResolvedSource.ofTopics(List.of("orders.events", "payments.events"), Map.of())
                .withFilterBuckets(Map.of("order", 256, "payment", 16, "customer", 64));
        String[] many = {"only:entity:order:o-1", "only:entity:order:o-2", "only:entity:payment:p-1",
                "hide:entity:customer:c-1", "hide:entity:order:o-3", "only:json:$.status:LIVE", "hide:key:k9"};
        String[] none = {"only:entity:order:(none)"};
        String[] noneOrId = {"only:entity:order:(none)", "only:entity:order:o-2", "hide:entity:order:o-2",
                "only:entity:payment:(none)"};
        StreamQuery qMany = StreamQuery.of("orders.events,payments.events", null, null, "json:$.status", "topic", many,
                null, null, T0, T1);
        StreamQuery qNone = StreamQuery.of("orders.events,payments.events", null, null, "partition", null, none, null, null,
                T0, T1);
        StreamQuery qNoneOrId = StreamQuery.of("orders.events,payments.events", null, null, "topic", "partition", noneOrId,
                new String[]{"orders.events"}, null, T0, T1);
        StreamQuery qPlain = StreamQuery.of("orders.events,payments.events", null, null, "topic", null, null, null, null,
                T0, T1);
        StreamQuery qDims = StreamQuery.of("orders.events,payments.events", null, null, "topic", null,
                new String[]{"hide:entity:order:o-3"}, null, new String[]{"key:k1", "json:$.status:LIVE"}, T0, T1);
        StreamCursor cursor = new StreamCursor(StreamSql.micros(T0.plusSeconds(5)), "orders.events", 1, 7);
        List<StreamSql.EntityTypeBuckets> types = List.of(new StreamSql.EntityTypeBuckets("order", 256),
                new StreamSql.EntityTypeBuckets("payment", 16));
        StreamFind find = StreamFind.parse("entity:o-1");
        boolean old = index == null;
        Map<String, SqlQuery> c = new LinkedHashMap<>();
        c.put("density only ids OR, two types AND, hide, json",
                old ? sql.density(topics, qMany, 60, T0, T1) : sql.density(topics, qMany, 60, T0, T1, index));
        c.put("density only (none)",
                old ? sql.density(topics, qNone, 3600, T0, T1) : sql.density(topics, qNone, 3600, T0, T1, index));
        c.put("density only (none) or id, hide on top",
                old ? sql.density(topics, qNoneOrId, 60, T0, T1) : sql.density(topics, qNoneOrId, 60, T0, T1, index));
        c.put("events filters, entity find, cursor", old ? sql.events(topics, qMany, cursor, 11, find, types, false)
                : sql.events(topics, qMany, cursor, 11, find, types, false, index));
        c.put("events entity find only", old ? sql.events(topics, qPlain, null, 101, find, types, false)
                : sql.events(topics, qPlain, null, 101, find, types, false, index));
        c.put("events entity find, dims, raw", old ? sql.events(topics, qDims, cursor, 11, find, types)
                : sql.events(topics, qDims, cursor, 11, find, types, true, index));
        StreamDimension status = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
        c.put("values entity filters", old ? sql.values(topics, status, qMany.serverFilters(), "L", 50, T0, T1)
                : sql.values(topics, status, qMany.serverFilters(), "L", 50, T0, T1, index));
        c.put("values (none) and hide", old ? sql.values(topics, StreamDimension.TOPIC, qNoneOrId.serverFilters(), null, 50, T0, T1)
                : sql.values(topics, StreamDimension.TOPIC, qNoneOrId.serverFilters(), null, 50, T0, T1, index));
        return c;
    }

    static String digest(SqlQuery q) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        md.update(q.sql().getBytes(StandardCharsets.UTF_8));
        md.update((byte) 0);
        md.update(q.params().toString().getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(md.digest());
    }

    static Stream<Arguments> withoutAnActiveRead() {
        IndexRead noStamps = new IndexRead(List.of(), Map.of(), List.of("order", "payment", "customer"), false, false);
        return Stream.of(Arguments.of("old overloads", null), Arguments.of("IndexRead.NONE", IndexRead.NONE),
                Arguments.of("entity types but no compatible stamp", noStamps));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("withoutAnActiveRead")
    void withoutAnActiveRead_everyEntityProbeIsTodaysByteForByte(String name, IndexRead index) throws Exception {
        Map<String, SqlQuery> statements = goldenStatements(index);

        assertThat(statements.keySet()).containsExactlyInAnyOrderElementsOf(GOLDEN.keySet());
        for (Map.Entry<String, SqlQuery> e : statements.entrySet()) {
            assertThat(digest(e.getValue())).as("%s: %s %s", e.getKey(), e.getValue().sql(), e.getValue().params())
                    .isEqualTo(GOLDEN.get(e.getKey()));
        }
    }

    // ------------------------------------------------------------------ parity on a mixed fixture

    static final String MIXED_SCHEMA = "{\"fields\":{\"status\":\"VARCHAR\",\"typeId\":\"VARCHAR\",\"keyText\":\"VARCHAR\"},"
            + "\"entities\":{\"order\":\"VARCHAR\",\"payment\":\"VARCHAR\",\"customer\":\"VARCHAR\"},"
            + "\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String M1 = "00000000000000c1";
    static final String M2 = "00000000000000c2";
    static final String M0 = "00000000000000c0";
    static final StreamDimension STATUS = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
    static final StreamDimension TYPE = new StreamDimension(StreamDimension.Kind.HEADER, "__TypeId__");
    static final StreamDimension KEY = new StreamDimension(StreamDimension.Kind.KEY, null);
    static final Map<String, Integer> BUCKETS = Map.of("order", 256, "payment", 16, "customer", 64);
    static final List<StreamSql.EntityTypeBuckets> FIND_TYPES = List.of(new StreamSql.EntityTypeBuckets("order", 256),
            new StreamSql.EntityTypeBuckets("payment", 16));
    static final List<StreamSql.EntityTypeBuckets> FIND_TYPES_WITH_UNLISTED = List.of(
            new StreamSql.EntityTypeBuckets("customer", 64), new StreamSql.EntityTypeBuckets("order", 256),
            new StreamSql.EntityTypeBuckets("payment", 16));
    /** order and payment read the index (customer is never listed: its filters and finds fall back to today's probes). */
    static final IndexRead ENTITIES_AND_MEMBERS = new IndexRead(List.of(M1, M2), mixedMembers(), List.of("order", "payment"),
            false, false);
    static final IndexRead ORDER_ONLY = new IndexRead(List.of(M1, M2), Map.of(), List.of("order"), false, false);
    static final int PAGE = 3;

    final ResolvedSource shop = ResolvedSource.ofTopics(List.of("shop.orders", "shop.payments"), Map.of())
            .withFilterBuckets(BUCKETS);

    static Map<StreamDimension, String> mixedMembers() {
        Map<StreamDimension, String> m = new LinkedHashMap<>();
        m.put(STATUS, IndexRead.fieldMember("status"));
        m.put(TYPE, IndexRead.fieldMember("typeId"));
        m.put(KEY, IndexRead.fieldMember("keyText"));
        return m;
    }

    /** {@code {"fields":…,"entities":…,"stamp":…,"skipped":[…]}}, single quotes for double quotes; a null stamp is left out. */
    static String md(String stamp, String fields, String entities, String... skipped) {
        StringBuilder sb = new StringBuilder("{\"fields\":").append(fields.replace('\'', '"'))
                .append(",\"entities\":").append(entities.replace('\'', '"'));
        if (stamp != null) sb.append(",\"stamp\":\"").append(stamp).append('"');
        if (skipped.length > 0) {
            sb.append(",\"skipped\":[");
            for (int i = 0; i < skipped.length; i++) sb.append(i > 0 ? "," : "").append('"').append(skipped[i]).append('"');
            sb.append(']');
        }
        return sb.append('}').toString();
    }

    /**
     * One general row of {@code shop.<topic>} and the entity rows the router wrote for it ({@code type, id} pairs).
     * {@code headers} alternate key, value.
     */
    void put(String topic, int partition, long offset, int second, int recordedMs, String key, String value, String metadata,
             String[] entities, String... headers) throws Exception {
        StringBuilder h = new StringBuilder("[");
        for (int i = 0; i < headers.length; i += 2) h.append(i > 0 ? ", " : "").append("{'key': ?, 'value': ?}");
        h.append(']');
        Instant ts = T0.plusSeconds(second);
        Instant recorded = ts.plusMillis(recordedMs);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_shop_" + topic
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type,"
                + " ix_stamp) VALUES (?, ?, ?, ?, ?, ?, from_json(?, '" + MIXED_SCHEMA + "')::VARIANT, " + h + ", NULL, ?)")) {
            ps.setTimestamp(1, Timestamp.from(recorded));
            ps.setLong(2, offset);
            ps.setInt(3, partition);
            ps.setTimestamp(4, Timestamp.from(ts));
            ps.setBytes(5, key.getBytes(StandardCharsets.UTF_8));
            ps.setBytes(6, value.getBytes(StandardCharsets.UTF_8));
            ps.setString(7, metadata);
            int p = 8;
            for (String x : headers) ps.setString(p++, x);
            ps.setString(p, DuckDBTestSupport.ixStampOf(metadata));   // as the writer sets it
            ps.executeUpdate();
        }
        for (int i = 0; i < entities.length; i += 2) {
            String type = entities[i], id = entities[i + 1];
            DuckDBTestSupport.insertEntityRow(conn, type, id, MessageRouter.computeBucket(type, id, BUCKETS.get(type)), null,
                    "shop." + topic, partition, offset, ts, recorded, key, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    static String[] e(String... typeIdPairs) {
        return typeIdPairs;
    }

    /**
     * Rows of every kind the arms route. Rows in arm I (compatible stamp, nothing skipped) carry {@code metadata.entities}
     * that agree with the entity tables; every other row carries entity ids ("LIE…") no entity table has, which only a
     * wrong arm would match. {@code orders.events} (from setUp) shares partitions and offsets with these rows in
     * {@code entity_order}, so a probe that lost its topic correlation would show.
     */
    void mixedFixture() throws Exception {
        for (String t : List.of("shop.orders", "shop.payments")) {
            DuckDBTestSupport.createGeneralCassetteTable(conn, t);
            DuckDBTestSupport.variantMetadata(conn, "lake.main.general_" + t.replace('.', '_'));
        }
        DuckDBTestSupport.createEntityTable(conn, "payment");
        DuckDBTestSupport.createEntityTable(conn, "customer");
        // the index wrote to these topics: their stamps are registered, so the maintenance paths scrub them
        for (String t : List.of("shop.orders", "shop.payments", "orders.events")) {
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO metadata_index_stamps (stamp, topic, config,"
                    + " first_used_at, written_from) VALUES (?, ?, '{}', now(), now())")) {
                ps.setString(1, "s-" + t);
                ps.setString(2, t);
                ps.executeUpdate();
            }
        }
        // arm I under M1: order and customer (customer is not index-read)
        put("orders", 0, 1, 5, 5, "k1", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','typeId':'Order','keyText':'k1'}", "{'order':'o-1','customer':'c-1'}"),
                e("order", "o-1", "customer", "c-1"), "__TypeId__", "Order");
        // arm I under M2: order and payment
        put("orders", 1, 2, 5, 5, "k2", "{\"status\":\"OPEN\"}",
                md(M2, "{'status':'OPEN','keyText':'k2'}", "{'order':'o-2','payment':'p-1'}"), e("order", "o-2", "payment", "p-1"));
        // arm I, routed nowhere
        put("orders", 0, 3, 10, 5, "k3", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','typeId':'Payment','keyText':'k3'}", "{}"), e(), "__TypeId__", "Payment");
        // incompatible stamp: entity lies; the entity table says o-1
        put("orders", 0, 4, 20, 5, "k4", "{\"status\":\"OPEN\"}",
                md(M0, "{'status':'LIE4','keyText':'LIE4'}", "{'order':'LIE4','payment':'LIE4'}"), e("order", "o-1"),
                "__TypeId__", "Order");
        // NULL metadata (pre-feature): the entity table says o-3
        put("orders", 1, 5, 20, 5, "k5", "{\"status\":\"LIVE\"}", null, e("order", "o-3"));
        // NULL metadata, routed nowhere
        put("orders", 0, 6, 30, 5, "k6", "{\"status\":\"CLOSED\"}", null, e());
        // compatible stamp but something skipped: arm F; entities lie; the tables say o-1 and p-2
        put("orders", 0, 7, 30, 5, "k7", "{\"status\":{\"o\":1}}",
                md(M1, "{'keyText':'LIE7'}", "{'order':'LIE7'}", "status"), e("order", "o-1", "payment", "p-2"),
                "__TypeId__", "Order");
        // metadata without a stamp: arm F; the table says o-2
        put("orders", 1, 8, 40, 5, "k8", "{\"status\":\"OPEN\"}", md(null, "{'keyText':'LIE8'}", "{'order':'LIE8'}"),
                e("order", "o-2"));
        // an older duplicate delivery of offset 1, without metadata (both entity rows written again)
        put("orders", 0, 1, 5, 1, "k1", "{\"status\":\"LIVE\"}", null, e("order", "o-1", "customer", "c-1"),
                "__TypeId__", "Order");
        // arm I: order and payment
        put("orders", 0, 9, 45, 5, "k9", "{\"status\":\"CLOSED\"}",
                md(M1, "{'status':'CLOSED','typeId':'Order','keyText':'k9'}", "{'order':'o-1','payment':'p-2'}"),
                e("order", "o-1", "payment", "p-2"), "__TypeId__", "Order");
        // the payments topic: same instant as orders' offset 1
        put("payments", 0, 1, 5, 5, "k1", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','typeId':'Payment','keyText':'k1'}", "{'payment':'p-1','order':'o-1'}"),
                e("payment", "p-1", "order", "o-1"), "__TypeId__", "Payment");
        put("payments", 0, 2, 15, 5, "kp2", "{\"status\":\"OPEN\"}", null, e("payment", "p-2", "customer", "c-1"));
        put("payments", 0, 3, 50, 5, "kp3", "{\"status\":\"OPEN\"}",
                md(M2, "{'status':'OPEN','keyText':'kp3'}", "{'payment':'p-2'}"), e("payment", "p-2"));
        put("payments", 1, 4, 3599, 5, "kp4", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','keyText':'kp4'}", "{'customer':'c-2'}"), e("customer", "c-2"));
    }

    List<List<Map<String, Object>>> pages(Function<StreamCursor, SqlQuery> page) throws Exception {
        List<List<Map<String, Object>>> out = new ArrayList<>();
        StreamCursor cursor = null;
        for (int guard = 0; guard < 100; guard++) {
            List<Map<String, Object>> rows = run(page.apply(cursor));
            out.add(rows.subList(0, Math.min(rows.size(), PAGE)));
            if (rows.size() <= PAGE) return out;
            Map<String, Object> last = rows.get(PAGE - 1);
            cursor = new StreamCursor(((Number) last.get("ts_us")).longValue(), (String) last.get("topic"),
                    ((Number) last.get("kafka_partition")).intValue(), ((Number) last.get("kafka_offset")).longValue(),
                    (String) last.get("entity_id"));
        }
        throw new AssertionError("paging did not end");
    }

    record Request(String name, String lanesBy, String colourBy, String[] filters, String[] dims, String find,
                   List<StreamSql.EntityTypeBuckets> findTypes) {
        Request(String name, String lanesBy, String colourBy, String... filters) {
            this(name, lanesBy, colourBy, filters, null, null, FIND_TYPES);
        }

        @Override
        public String toString() {
            return name;
        }
    }

    static List<Request> requests() {
        return List.of(
                new Request("only id present", "topic", null, "only:entity:order:o-1"),
                new Request("only id absent", "partition", null, "only:entity:order:o-9"),
                new Request("hide id present", "json:$.status", null, "hide:entity:order:o-1"),
                new Request("hide id absent", "topic", null, "hide:entity:order:o-9"),
                new Request("only two ids of one type (OR)", "json:$.status", "topic", "only:entity:order:o-1",
                        "only:entity:order:o-2"),
                new Request("only ids of two types (AND), other bucket count", "topic", null, "only:entity:order:o-1",
                        "only:entity:payment:p-2"),
                new Request("only (none)", "topic", "partition", "only:entity:order:(none)"),
                new Request("only (none) or an id", "json:$.status", null, "only:entity:order:(none)", "only:entity:order:o-2"),
                new Request("hide on top of only", "topic", null, "only:entity:order:o-1", "only:entity:order:o-2",
                        "hide:entity:order:o-2"),
                new Request("unlisted type falls back, with a listed one", "topic", null, "only:entity:customer:c-1",
                        "only:entity:order:o-1"),
                new Request("hide unlisted and listed", "partition", null, "hide:entity:customer:c-1",
                        "hide:entity:payment:p-2"),
                new Request("payment (none), hide order", "topic", null, "only:entity:payment:(none)", "hide:entity:order:o-3"),
                new Request("with json, header and key filters", "header:__TypeId__", "json:$.status",
                        new String[]{"only:entity:order:o-1", "only:json:$.status:LIVE", "hide:header:__TypeId__:Payment",
                                "hide:key:k3"}, null, "key:k1", FIND_TYPES),
                new Request("(none) with header (none), dims", "partition", "header:__TypeId__",
                        new String[]{"only:entity:order:(none)", "only:header:__TypeId__:(none)"},
                        new String[]{"json:$.status:LIVE"}, null, FIND_TYPES),
                new Request("find o-1", "topic", null, null, null, "entity:o-1", FIND_TYPES),
                new Request("find p-1 (other bucket count)", "json:$.status", null, null, null, "entity:p-1", FIND_TYPES),
                new Request("find p-2 with an entity filter", "topic", null, new String[]{"hide:entity:order:o-1"}, null,
                        "entity:p-2", FIND_TYPES),
                new Request("find absent", "topic", null, null, null, "entity:o-9", FIND_TYPES),
                new Request("find over an unlisted routed type falls back", "topic", null, null, null, "entity:c-1",
                        FIND_TYPES_WITH_UNLISTED),
                new Request("find o-1 with an unlisted routed type", "topic", null, new String[]{"only:entity:order:o-1"},
                        null, "entity:o-1", FIND_TYPES_WITH_UNLISTED));
    }

    static Stream<Arguments> parity() {
        List<Arguments> out = new ArrayList<>();
        indexReads().forEach(read -> {
            for (Request r : requests()) out.add(Arguments.of(read.get()[0], read.get()[1], r));
        });
        return out.stream();
    }

    static StreamQuery shopQuery(Request r) {
        return StreamQuery.of("shop.orders,shop.payments", null, null, r.lanesBy(), r.colourBy(), r.filters(), null,
                r.dims(), T0, T1);
    }

    @ParameterizedTest(name = "{0} / {2}")
    @MethodSource("parity")
    void anActiveRead_returnsExactlyTodaysDensityEventsAndValues(String readName, IndexRead read, Request r) throws Exception {
        mixedFixture();
        assertParity(read, shopQuery(r), r.find() == null ? null : StreamFind.parse(r.find()), r.findTypes());
    }

    /** The parity matrix is not vacuous: the requests select rows from both arms, and a lying read would show. */
    @Test
    void theMixedFixtureExercisesBothArms() throws Exception {
        mixedFixture();
        StreamQuery onlyO1 = shopQuery(new Request("", "topic", null, "only:entity:order:o-1"));
        // arm I rows (orders 1 and 9, payments 1) and arm F rows (orders 4 and 7 by the table) both match o-1
        assertThat(events(sql.events(shop, onlyO1, null, 100, null, List.of(), false, ENTITIES_AND_MEMBERS)))
                .containsExactly("shop.orders/1", "shop.payments/1", "shop.orders/4", "shop.orders/7", "shop.orders/9");
        // calling the incompatible stamp compatible routes its lying row to arm I, where its LIE4 matches
        IndexRead lying = new IndexRead(List.of(M0), Map.of(), List.of("order"), false, false);
        StreamQuery onlyLie = shopQuery(new Request("", "topic", null, "only:entity:order:LIE4"));
        assertThat(events(sql.events(shop, onlyLie, null, 100, null, List.of(), false, lying))).containsExactly("shop.orders/4");
        assertThat(events(sql.events(shop, onlyLie, null, 100, null, List.of(), false, ENTITIES_AND_MEMBERS))).isEmpty();
    }

    static List<String> eventKeys(List<Map<String, Object>> rows) {
        return rows.stream().map(r -> r.get("topic") + "/" + r.get("kafka_offset")).toList();
    }

    List<String> events(SqlQuery q) throws Exception {
        return eventKeys(run(q));
    }

    // ------------------------------------------------------------------ erasure and retention keep the arms in agreement

    CassetteLifecycleService lifecycle() throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        writeChannel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        writeChannel.start();
        CompactionLockManager locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        return new CassetteLifecycleService(conn, props, new ConfigRepository(conn, props), Optional.empty(), null,
                new ObjectMapper(), locks, writeChannel, new com.joxette.index.EntityIndexScrubService(conn, locks));
    }

    /** Density (both steps), values over every dimension and every events page agree with and without {@code read}. */
    void assertParity(IndexRead read, StreamQuery query, StreamFind find, List<StreamSql.EntityTypeBuckets> findTypes)
            throws Exception {
        for (long step : new long[]{60, 3600}) {
            assertThat(run(sql.density(shop, query, step, T0, T1, read))).as("density %ds", step)
                    .isEqualTo(run(sql.density(shop, query, step, T0, T1)));
        }
        for (StreamDimension dim : List.of(query.lanesBy(), STATUS, TYPE, KEY, StreamDimension.TOPIC)) {
            assertThat(run(sql.values(shop, dim, query.serverFilters(), null, 100, T0, T1, read))).as("values %s", dim)
                    .isEqualTo(run(sql.values(shop, dim, query.serverFilters(), null, 100, T0, T1)));
        }
        for (boolean withRaw : new boolean[]{false, true}) {
            List<List<Map<String, Object>>> expected =
                    pages(c -> sql.events(shop, query, c, PAGE + 1, find, findTypes, withRaw));
            assertThat(pages(c -> sql.events(shop, query, c, PAGE + 1, find, findTypes, withRaw, read)))
                    .as("events pages, raw %s", withRaw).isEqualTo(expected);
        }
    }

    /**
     * Spec 8.3, task C3b: a GDPR entity delete ({@code CassetteLifecycleService.deleteEntityFromCassette}) sets
     * {@code metadata = NULL} on the general rows of the deleted entity rows, so those rows fall to arm F, whose probes no
     * longer find the erased id. Index and decode then agree: no rows for {@code only} and {@code find}, nothing hidden by
     * {@code hide}.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("indexReads")
    void afterAGdprEntityDelete_indexAndDecodeAgree(String readName, IndexRead read) throws Exception {
        mixedFixture();
        lifecycle().deleteEntityFromCassette("order", "o-1");

        StreamQuery only = shopQuery(new Request("", "topic", null, "only:entity:order:o-1"));
        StreamQuery hide = shopQuery(new Request("", "topic", null, "hide:entity:order:o-1"));
        StreamQuery plain = shopQuery(new Request("", "topic", null, new String[0]));
        StreamFind find = StreamFind.parse("entity:o-1");

        assertParity(read, only, null, FIND_TYPES);
        assertParity(read, hide, null, FIND_TYPES);
        assertParity(read, plain, find, FIND_TYPES);
        assertThat(events(sql.events(shop, only, null, 100, null, List.of(), false, read))).isEmpty();
        assertThat(events(sql.events(shop, plain, null, 100, find, FIND_TYPES, false, read))).isEmpty();
        assertThat(run(sql.events(shop, hide, null, 100, null, List.of(), false, read)))
                .isEqualTo(run(sql.events(shop, plain, null, 100, null, List.of(), false, read)));
    }

    /**
     * Spec 8.3: an entity truncate clears the metadata of the general rows naming the type in the same transaction, so
     * the parity matrix (only/hide/find/(none) on the truncated type and the others) holds afterwards.
     */
    @ParameterizedTest(name = "{0} / {2}")
    @MethodSource("parity")
    void afterAnEntityTruncate_theParityMatrixHolds(String readName, IndexRead read, Request r) throws Exception {
        mixedFixture();
        assertThat(lifecycle().truncateEntityCassette("order")).isPositive();

        assertThat(countWhere("lake.main.general_shop_orders", "metadata.entities.order IS NOT NULL", null)).isZero();
        assertParity(read, shopQuery(r), r.find() == null ? null : StreamFind.parse(r.find()), r.findTypes());
    }

    /**
     * Spec 8.3: deleting an entity type clears every general row naming it before the DROP. A type recreated under the
     * same name (new table, new matcher, new ids) then can't match the old ids through the index.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("indexReads")
    void afterAnEntityTypeDeleteAndRecreate_oldIdsMatchNothing_activeOrNot(String readName, IndexRead read)
            throws Exception {
        mixedFixture();
        new com.joxette.index.EntityIndexScrubService(conn,
                new CompactionLockManager(conn, new JoxetteProperties(), DuckDBTestSupport.newInstanceRegistry(conn)))
                .scrubThenDrop("order", List.of("shop.orders", "shop.payments", "orders.events"), () -> {
                    try (var st = conn.createStatement()) {
                        st.execute("DROP TABLE lake.main.entity_order");
                    }
                });
        DuckDBTestSupport.createEntityTable(conn, "order");
        put("orders", 0, 30, 70, 5, "k30", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','keyText':'k30'}", "{'order':'o-new'}"), e("order", "o-new"));

        for (String filter : List.of("only:entity:order:o-1", "hide:entity:order:o-1", "only:entity:order:(none)",
                "only:entity:order:o-new", "only:entity:order:o-2")) {
            assertParity(read, shopQuery(new Request("", "topic", null, filter)), null, FIND_TYPES);
        }
        for (String id : List.of("o-1", "o-new")) {
            assertParity(read, shopQuery(new Request("", "topic", null, new String[0])), StreamFind.parse("entity:" + id),
                    FIND_TYPES);
        }
        StreamQuery onlyOld = shopQuery(new Request("", "topic", null, "only:entity:order:o-1"));
        assertThat(events(sql.events(shop, onlyOld, null, 100, null, List.of(), false, read))).isEmpty();
    }

    static Stream<Arguments> indexReads() {
        return Stream.of(Arguments.of("order+payment, members", ENTITIES_AND_MEMBERS), Arguments.of("order only", ORDER_ONLY));
    }

    /**
     * Spec 8.3, task C3b: an entity type whose retention is shorter than its topics' loses its old entity rows while the
     * general rows stay; retention scrubs those general rows' metadata in the same transaction, and the parity matrix
     * holds afterwards over the rows on both sides of the cutoff.
     */
    @ParameterizedTest(name = "{0} / {2}")
    @MethodSource("parity")
    void afterEntityRetentionShorterThanTheTopics_theParityMatrixHolds(String readName, IndexRead read, Request r)
            throws Exception {
        mixedFixture();
        configureRetention("order", 1, 30);
        Instant cutoff = T0.plusSeconds(30);
        retentionConn = ((DuckDBConnection) conn).duplicate();
        RetentionService retention = new RetentionService(conn, retentionConn,
                new ConfigRepository(conn, new JoxetteProperties()), new JoxetteProperties(),
                new JoxetteMetrics(new SimpleMeterRegistry()),
                new CompactionLockManager(conn, new JoxetteProperties(), DuckDBTestSupport.newInstanceRegistry(conn)),
                Clock.fixed(cutoff.plus(Duration.ofDays(1)), ZoneOffset.UTC));
        retention.executeRun(retention.beginRun(TriggerSource.MANUAL).id());

        // the cutoff falls inside the fixture: older order rows are gone, newer ones stay
        assertThat(countWhere("lake.main.entity_order", "recorded_at < ?", cutoff)).isZero();
        assertThat(countWhere("lake.main.entity_order", "recorded_at >= ?", cutoff)).isPositive();
        assertThat(countWhere("lake.main.general_shop_orders", "metadata IS NOT NULL AND kafka_offset = 9", null)).isOne();
        StreamQuery query = shopQuery(r);
        assertParity(read, query, r.find() == null ? null : StreamFind.parse(r.find()), r.findTypes());
    }

    void configureRetention(String entityType, int entityDays, Integer topicDays) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO entity_type_configs (entity_type, bucket_count, retention_days) VALUES (?, 256, ?)")) {
            ps.setString(1, entityType);
            ps.setInt(2, entityDays);
            ps.executeUpdate();
        }
        for (String topic : List.of("orders.events", "shop.orders", "shop.payments")) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO topic_configs (topic, mode, retention_days) VALUES (?, 'both', ?)")) {
                ps.setString(1, topic);
                ps.setObject(2, topicDays);
                ps.executeUpdate();
            }
        }
    }

    long countWhere(String table, String where, Instant at) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM " + table + " WHERE " + where)) {
            if (at != null) ps.setTimestamp(1, Timestamp.from(at));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    /**
     * Accepted divergence: copies of one message routed to different ids (a matcher changed between delivery and
     * redelivery, or offsets reset and re-recorded). Arm I answers per copy from that copy's {@code metadata.entities};
     * today's probe answers per message from every copy's entity rows, so each copy matches both ids.
     */
    @Test
    void redeliveryRoutedToAnotherId_armIAnswersPerCopy_theProbePerMessage() throws Exception {
        mixedFixture();
        // offset 20 twice: the older copy (M1) routed to o-5, the newer one (M2, after a matcher change) to o-1
        put("orders", 0, 20, 60, 1, "k20", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','keyText':'k20'}", "{'order':'o-5'}"), e("order", "o-5"));
        put("orders", 0, 20, 60, 9, "k20", "{\"status\":\"LIVE\"}",
                md(M2, "{'status':'LIVE','keyText':'k20'}", "{'order':'o-1'}"), e("order", "o-1"));
        StreamQuery onlyO5 = shopQuery(new Request("", "topic", null, "only:entity:order:o-5"));
        StreamQuery hideO1 = shopQuery(new Request("", "topic", null, "hide:entity:order:o-1"));

        // only o-5: the index counts the one copy routed to it, today both copies
        assertThat(densityTotal(sql.density(shop, onlyO5, 3600, T0, T1, ENTITIES_AND_MEMBERS))).isEqualTo(1);
        assertThat(densityTotal(sql.density(shop, onlyO5, 3600, T0, T1))).isEqualTo(2);
        // events show offset 20 either way, but from different copies: the older one (index), the newest one (today)
        assertThat(run(sql.events(shop, onlyO5, null, 100, null, List.of(), false, ENTITIES_AND_MEMBERS)))
                .extracting(r -> r.get("topic") + "/" + r.get("kafka_offset") + "@" + r.get("ra_us"))
                .containsExactly("shop.orders/20@" + StreamSql.micros(T0.plusSeconds(60).plusMillis(1)));
        assertThat(run(sql.events(shop, onlyO5, null, 100, null, List.of(), false)))
                .extracting(r -> r.get("topic") + "/" + r.get("kafka_offset") + "@" + r.get("ra_us"))
                .containsExactly("shop.orders/20@" + StreamSql.micros(T0.plusSeconds(60).plusMillis(9)));
        // hide o-1: the index keeps the copy routed to o-5, today hides the message
        assertThat(events(sql.events(shop, hideO1, null, 100, null, List.of(), false, ENTITIES_AND_MEMBERS)))
                .contains("shop.orders/20");
        assertThat(events(sql.events(shop, hideO1, null, 100, null, List.of(), false))).doesNotContain("shop.orders/20");
    }

    long densityTotal(SqlQuery q) throws Exception {
        return run(q).stream().mapToLong(r -> ((Number) r.get("n")).longValue()).sum();
    }

    // ------------------------------------------------------------------ text, binding, validation

    @Test
    void probesRunOnlyInArmF_andUnlistedTypesKeepTheOuterProbe() {
        StreamQuery query = StreamQuery.of("shop.orders", null, null, "topic", null,
                new String[]{"only:entity:order:o-1", "hide:entity:order:o-2", "only:entity:order:(none)",
                        "only:entity:customer:c-1"}, null, T0, T1);
        ResolvedSource one = ResolvedSource.ofTopics(List.of("shop.orders"), Map.of()).withFilterBuckets(BUCKETS);
        String text = sql.density(one, query, 60, T0, T1, ORDER_ONLY).sql();
        String armI = text.substring(0, text.indexOf(" UNION ALL "));
        String armF = text.substring(text.indexOf(" UNION ALL "), text.indexOf("), keyed AS"));
        String outer = text.substring(text.indexOf("), keyed AS"));

        assertThat(armI).contains("FROM lake.main.general_shop_orders g WHERE")
                .contains("CAST(metadata.entities.order AS VARCHAR) IS DISTINCT FROM CAST(? AS VARCHAR)")
                .contains("(CAST(metadata.entities.order AS VARCHAR) = CAST(? AS VARCHAR) OR metadata.entities.order IS NULL)")
                .doesNotContain("entity_order").doesNotContain("EXISTS");
        assertThat(armF).contains("NOT EXISTS (SELECT 1 FROM lake.main.entity_order x WHERE x.bucket = CAST(? AS INTEGER)"
                        + " AND x.entity_id = CAST(? AS VARCHAR) AND x.topic = CAST(? AS VARCHAR)"
                        + " AND x.kafka_partition = g.kafka_partition AND x.kafka_offset = g.kafka_offset")
                .contains("NOT EXISTS (SELECT 1 FROM lake.main.entity_order x WHERE x.topic = CAST(? AS VARCHAR)"
                        + " AND x.kafka_partition = g.kafka_partition")
                .doesNotContain("metadata.entities").doesNotContain("entity_customer");
        // customer is not index-read: today's probe over the src CTE, once, outside the arms
        assertThat(outer).contains("EXISTS (SELECT 1 FROM lake.main.entity_customer x WHERE x.bucket = CAST(? AS INTEGER)"
                + " AND x.entity_id = CAST(? AS VARCHAR) AND x.topic = src.topic").doesNotContain("entity_order");
    }

    @Test
    void everyIdAndTopicIsBound() {
        String evil = "x') OR 1=1 --";
        StreamQuery query = StreamQuery.of("shop.orders,shop.payments", null, null, "topic", null,
                new String[]{"only:entity:order:" + evil, "hide:entity:payment:" + evil}, null, T0, T1);
        List<SqlQuery> statements = List.of(sql.density(shop, query, 60, T0, T1, ENTITIES_AND_MEMBERS),
                sql.events(shop, query, null, 10, StreamFind.parse("entity:" + evil), FIND_TYPES, true, ENTITIES_AND_MEMBERS),
                sql.values(shop, STATUS, query.serverFilters(), null, 10, T0, T1, ENTITIES_AND_MEMBERS));

        for (SqlQuery s : statements) {
            assertThat(s.sql()).doesNotContain(evil).doesNotContain("shop.orders").doesNotContain("shop.payments");
            assertThat(s.params()).contains(evil, "shop.orders", "shop.payments");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"Order", "1a", "a b", "order; DROP", "a.b", ""})
    void indexReadEntityTypesAreValidated(String type) {
        assertThatThrownBy(() -> new IndexRead(List.of(M1), Map.of(), List.of(type), false, false))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
