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
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Spec 8.3 (task C4): with {@code entity:T} lanes or colour on a topics source, density and values read the general
 * tables in arm I ({@code entity_id = CAST(metadata.entities.T AS VARCHAR)}, rows without one leave the view) and
 * {@code entity_T} in arm F, restricted to rows whose own stamp is not compatible; {@code unattributed} counts arm I rows
 * without an id plus today's {@code NOT EXISTS} over the rest. Events, and statements reading {@code messageType}, keep
 * reading the entity table. Without an active read (or without {@code lanesFromGeneral}) every statement is byte for
 * byte what it was; with one the results are today's while a message's general and entity rows carry the same metadata.
 */
class StreamSqlIndexLanesTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-07T11:00:00Z");
    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String S1 = "00000000000000c1";
    static final IndexRead LANES = new IndexRead(List.of(S1), Map.of(), List.of(), true, false);

    Connection conn;
    Connection retentionConn;
    DuckLakeWriteChannel writeChannel;
    final StreamSql sql = new StreamSql();
    final ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of("orders.events", false))
            .withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "orders.events");
        DuckDBTestSupport.variantMetadata(conn, "lake.main.general_orders_events");
        DuckDBTestSupport.createEntityTable(conn, "order");
        DuckDBTestSupport.variantMetadata(conn, "lake.main.entity_order");
        message(1, "o-1", true);
        message(2, "o-1", false);
        message(3, "o-2", true);
        message(4, null, true);
        message(5, null, false);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (writeChannel != null) writeChannel.stop();
        if (retentionConn != null) retentionConn.close();
        conn.close();
    }

    /** One message as the recorder writes it: a general row and (with an id) an entity row, both with the same metadata. */
    void message(long offset, String orderId, boolean indexed) throws Exception {
        String metadata = !indexed ? null : "{\"entities\":{" + (orderId == null ? "" : "\"order\":\"" + orderId + "\"")
                + "},\"stamp\":\"" + S1 + "\"}";
        Instant ts = T0.plusSeconds(offset * 61);
        DuckDBTestSupport.insertIndexedRow(conn, "orders.events", 0, offset, ts, "k" + offset, "{}", null, null, metadata, SCHEMA);
        if (orderId == null) return;
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket,"
                + " message_type, topic, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers)"
                + " VALUES (?, ?, ?, NULL, 'orders.events', ?, 0, ?, NULL, ?, from_json(?, '" + SCHEMA + "')::VARIANT, [])")) {
            ps.setTimestamp(1, Timestamp.from(ts.plusMillis(5)));
            ps.setString(2, orderId);
            ps.setInt(3, MessageRouter.computeBucket("order", orderId, 256));
            ps.setLong(4, offset);
            ps.setTimestamp(5, Timestamp.from(ts));
            ps.setBytes(6, "{}".getBytes());
            ps.setString(7, metadata);
            ps.executeUpdate();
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

    // ------------------------------------------------------------------ the brief's cases

    @Test
    void lanesDensityValuesAndUnattributed_matchTheEntityTableRead() throws Exception {
        StreamQuery query = StreamQuery.of("orders.events", null, null, "entity:order", null, null, null, T0, T1);
        StreamDimension lane = new StreamDimension(StreamDimension.Kind.ENTITY, "order");

        assertThat(run(sql.density(src, query, 60, T0, T1, LANES))).isEqualTo(run(sql.density(src, query, 60, T0, T1)));
        assertThat(run(sql.values(src, lane, List.of(), null, 10, T0, T1, LANES)))
                .isEqualTo(run(sql.values(src, lane, List.of(), null, 10, T0, T1)));
        assertThat(run(sql.unattributed(src, T0, T1, LANES))).isEqualTo(run(sql.unattributed(src, T0, T1)));
        assertThat(run(sql.unattributed(src, T0, T1)).getFirst().get("n")).isEqualTo(2L);
    }

    @Test
    void armI_readsTheGeneralTable() throws Exception {
        DuckDBTestSupport.insertIndexedRow(conn, "orders.events", 0, 9, T0.plusSeconds(9), "k9", "{}", null, null,
                "{\"entities\":{\"order\":\"o-9\"},\"stamp\":\"" + S1 + "\"}", SCHEMA);   // no entity row
        StreamDimension lane = new StreamDimension(StreamDimension.Kind.ENTITY, "order");

        assertThat(run(sql.values(src, lane, List.of(), null, 10, T0, T1, LANES))).extracting(r -> r.get("v")).contains("o-9");
        assertThat(run(sql.values(src, lane, List.of(), null, 10, T0, T1))).extracting(r -> r.get("v")).doesNotContain("o-9");
        assertThat(sql.density(src, StreamQuery.of("orders.events", null, null, "entity:order", null, null, null, T0, T1),
                60, T0, T1, LANES).sql()).contains("FROM lake.main.general_orders_events g WHERE TRUE")
                .contains("metadata.entities.order IS NOT NULL");
    }

    @Test
    void armF_readsOnlyEntityRowsWhoseOwnStampIsIncompatible() throws Exception {
        // an entity row with a compatible stamp but no general row: arm I doesn't see it (no general row), arm F skips it
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket,"
                + " message_type, topic, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers)"
                + " VALUES (?, 'o-8', 0, NULL, 'orders.events', 8, 0, ?, NULL, NULL, from_json(?, '" + SCHEMA + "')::VARIANT, [])")) {
            ps.setTimestamp(1, Timestamp.from(T0.plusSeconds(8)));
            ps.setTimestamp(2, Timestamp.from(T0.plusSeconds(8)));
            ps.setString(3, "{\"entities\":{\"order\":\"o-8\"},\"stamp\":\"" + S1 + "\"}");
            ps.executeUpdate();
        }
        StreamDimension lane = new StreamDimension(StreamDimension.Kind.ENTITY, "order");

        assertThat(run(sql.values(src, lane, List.of(), null, 10, T0, T1, LANES))).extracting(r -> r.get("v"))
                .doesNotContain("o-8");
        String text = sql.values(src, lane, List.of(), null, 10, T0, T1, LANES).sql();
        assertThat(text.substring(text.indexOf("FROM lake.main.entity_order g")))
                .contains("AND NOT COALESCE((CAST(metadata.stamp AS VARCHAR) IN (CAST(? AS VARCHAR)) AND metadata.skipped IS NULL), FALSE)");
    }

    // ------------------------------------------------------------------ byte for byte

    /**
     * Digests (SHA-256 of the SQL, a NUL, then the parameter list's toString) of entity-lane statements, captured from
     * StreamSql at 880baf3 (before C4) with the overloads without an index read ({@code OLD}) and with an active read
     * substituting {@code $.status} and {@code __TypeId__} ({@link #activeRead}, {@code ACTIVE}).
     */
    static final Map<String, String> OLD = Map.ofEntries(
            Map.entry("density lanes entity, colour json, filters, pinned", "5ca93d45a69512ad48dcd6a0854ef68f79dab59b40d7fc2b1db826a9da44a3ad"),
            Map.entry("density colour entity, same-type filters", "9d8a7259c0f23c732bbcfcba806a27e9f055729bfbaa40a1dfa531287b381516"),
            Map.entry("density lanes entity, colour messageType", "3869952d0a6295575874e9591760ac0030ee2260b99f92e75f232e9738f76e07"),
            Map.entry("density lanes entity, messageType filter", "687529bc7db4bcd0ce25a22475806000f6d04d539fdf5f96641c50922803166d"),
            Map.entry("values entity on lanes, filters", "5bdbdd252252d94a3630dec2ae5f32a8021228d2ac8287b0c0425e81afbd1200"),
            Map.entry("values json on lanes, messageType filter", "1424533d5cbdece734e97ba3fdf0d56870f399e7d54a93c1e4f14dbc250733a7"),
            Map.entry("values messageType on lanes", "64ee5347017dbfdebbdb21941125daf0fe7ab7a1373febbdb2a13baf55c8f683"),
            Map.entry("events lanes entity, filters, entity cursor", "7363d8c294c0dc8ed9735d8c0516aeb854b0dcbbdf095a5af271df91806a57f2"),
            Map.entry("events colour entity, entity find, raw", "94ca75ea4be95b97cb394f8861238c6fce7fb27e7a5fb1f69b8f8c867da06300"),
            Map.entry("unattributed", "cf331c1b756b1e26726deed7d9f0fcfa76bdd9748b701609b164e7af0057b782"));
    static final Map<String, String> ACTIVE = Map.ofEntries(
            Map.entry("density lanes entity, colour json, filters, pinned", "95b564abdaec05945391721d479fab477bac570117a03c2d2266842656d13a95"),
            Map.entry("density colour entity, same-type filters", "8f6418e90cfaff2b8c716013896941a216483a8de31e9c39a84024e3ea06abab"),
            Map.entry("density lanes entity, colour messageType", "9abfc84620e767480c38373d6f736c4434315daeaf8d81889b405f2dff825a6c"),
            Map.entry("density lanes entity, messageType filter", "eca37eb41121fbaac5beb70cf005136ccb3693df566b0e833bdca97428f1680f"),
            Map.entry("values entity on lanes, filters", "51a494a0ac8521fb1aa757f643f607a415358d9aacc7b7fb8a863b161884600c"),
            Map.entry("values json on lanes, messageType filter", "b86ea274f0b5f78c680cddca9707d38dbd1a9b62ca3d05a7a04a1765ac14d1c1"),
            Map.entry("values messageType on lanes", "79a75f2e92bfef1efda25db8a4dc693f987e77273d85f4ea4aacbcb81e85ffe7"),
            Map.entry("events lanes entity, filters, entity cursor", "e18753ee0f166d60fe5872cfe1c931f9d4478536fb57d46797ad23bd1e6423bd"),
            Map.entry("events colour entity, entity find, raw", "00b326fd2830a25a1dcfe17f9be1453099ea127c68929c8b90a897e5e6ffa03d"),
            Map.entry("unattributed", "cf331c1b756b1e26726deed7d9f0fcfa76bdd9748b701609b164e7af0057b782"));
    /** Statements that keep today's path even with {@code lanesFromGeneral}: events, and anything reading messageType. */
    static final List<String> KEEP_THE_ENTITY_TABLE = List.of("density lanes entity, colour messageType",
            "density lanes entity, messageType filter", "values json on lanes, messageType filter",
            "values messageType on lanes", "events lanes entity, filters, entity cursor",
            "events colour entity, entity find, raw");

    static final String C1 = "00000000000000c1";
    static final String C2 = "00000000000000c2";

    static Map<StreamDimension, String> goldenMembers() {
        Map<StreamDimension, String> m = new LinkedHashMap<>();
        m.put(new StreamDimension(StreamDimension.Kind.JSON, "$.status"), IndexRead.fieldMember("status"));
        m.put(new StreamDimension(StreamDimension.Kind.HEADER, "__TypeId__"), IndexRead.fieldMember("typeId"));
        return m;
    }

    static IndexRead activeRead(boolean lanesFromGeneral) {
        return new IndexRead(List.of(C1, C2), goldenMembers(), List.of(), lanesFromGeneral, false);
    }

    /** The golden statements, built with {@code index} (null: the overloads without one); unattributed reads it too. */
    static Map<String, SqlQuery> goldenStatements(IndexRead index) {
        StreamSql sql = new StreamSql();
        ResolvedSource lanes = ResolvedSource.ofTopics(List.of("orders.events", "payments.events"), Map.of())
                .withFilterBuckets(Map.of("payment", 16, "customer", 64, "order", 256))
                .withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        String t = "orders.events,payments.events";
        StreamQuery lanesJson = StreamQuery.of(t, null, null, "entity:order", "json:$.status",
                new String[]{"only:json:$.status:LIVE", "hide:key:k9", "only:entity:payment:p-1", "hide:entity:customer:c-1",
                        "hide:header:__TypeId__:X"}, new String[]{"o-1"}, null, T0, T1);
        StreamQuery colourEntity = StreamQuery.of(t, null, null, "topic", "entity:order",
                new String[]{"only:entity:order:o-1", "only:entity:order:o-2", "hide:entity:order:o-2"}, null, null, T0, T1);
        StreamQuery colourType = StreamQuery.of(t, null, null, "entity:order", "messageType", null, null, null, T0, T1);
        StreamQuery onlyType = StreamQuery.of(t, null, null, "entity:order", null, new String[]{"only:messageType:A"}, null,
                null, T0, T1);
        StreamDimension entity = new StreamDimension(StreamDimension.Kind.ENTITY, "order");
        StreamDimension status = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
        StreamDimension messageType = new StreamDimension(StreamDimension.Kind.MESSAGE_TYPE, null);
        StreamCursor entityCursor = new StreamCursor(StreamSql.micros(T0.plusSeconds(5)), "orders.events", 1, 7, "o-1");
        List<StreamSql.EntityTypeBuckets> findTypes = List.of(new StreamSql.EntityTypeBuckets("order", 256),
                new StreamSql.EntityTypeBuckets("payment", 16));
        boolean old = index == null;
        Map<String, SqlQuery> c = new LinkedHashMap<>();
        c.put("density lanes entity, colour json, filters, pinned",
                old ? sql.density(lanes, lanesJson, 60, T0, T1) : sql.density(lanes, lanesJson, 60, T0, T1, index));
        c.put("density colour entity, same-type filters",
                old ? sql.density(lanes, colourEntity, 3600, T0, T1) : sql.density(lanes, colourEntity, 3600, T0, T1, index));
        c.put("density lanes entity, colour messageType",
                old ? sql.density(lanes, colourType, 60, T0, T1) : sql.density(lanes, colourType, 60, T0, T1, index));
        c.put("density lanes entity, messageType filter",
                old ? sql.density(lanes, onlyType, 60, T0, T1) : sql.density(lanes, onlyType, 60, T0, T1, index));
        c.put("values entity on lanes, filters", old ? sql.values(lanes, entity, lanesJson.serverFilters(), "o-", 50, T0, T1)
                : sql.values(lanes, entity, lanesJson.serverFilters(), "o-", 50, T0, T1, index));
        c.put("values json on lanes, messageType filter", old ? sql.values(lanes, status, onlyType.serverFilters(), null, 50, T0, T1)
                : sql.values(lanes, status, onlyType.serverFilters(), null, 50, T0, T1, index));
        c.put("values messageType on lanes", old ? sql.values(lanes, messageType, List.of(), null, 50, T0, T1)
                : sql.values(lanes, messageType, List.of(), null, 50, T0, T1, index));
        c.put("events lanes entity, filters, entity cursor", old ? sql.events(lanes, lanesJson, entityCursor, 11, null, findTypes, false)
                : sql.events(lanes, lanesJson, entityCursor, 11, null, findTypes, false, index));
        StreamFind find = StreamFind.parse("entity:o-1");
        c.put("events colour entity, entity find, raw", old ? sql.events(lanes, colourEntity, null, 101, find, findTypes)
                : sql.events(lanes, colourEntity, null, 101, find, findTypes, true, index));
        c.put("unattributed", old ? sql.unattributed(lanes, T0, T1) : sql.unattributed(lanes, T0, T1, index));
        return c;
    }

    static Stream<Arguments> withoutGeneralLanes() {
        IndexRead noStamps = new IndexRead(List.of(), goldenMembers(), List.of("order"), true, true);
        return Stream.of(Arguments.of("old overloads", null, OLD), Arguments.of("IndexRead.NONE", IndexRead.NONE, OLD),
                Arguments.of("lanes from general but no compatible stamp", noStamps, OLD),
                Arguments.of("active read without lanes from general", activeRead(false), ACTIVE));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("withoutGeneralLanes")
    void withoutLanesFromGeneral_everyEntityLaneStatementIsUnchangedByteForByte(String name, IndexRead index,
                                                                                Map<String, String> golden) throws Exception {
        Map<String, SqlQuery> statements = goldenStatements(index);

        assertThat(statements.keySet()).containsExactlyInAnyOrderElementsOf(golden.keySet());
        for (Map.Entry<String, SqlQuery> e : statements.entrySet()) {
            assertThat(StreamSqlIndexArmsTest.digest(e.getValue())).as("%s: %s %s", e.getKey(), e.getValue().sql(),
                    e.getValue().params()).isEqualTo(golden.get(e.getKey()));
        }
    }

    /** Events and every statement reading messageType ignore {@code lanesFromGeneral}: an entity row's message_type is the matcher's label. */
    @Test
    void eventsAndMessageTypeStatements_keepReadingTheEntityTable() throws Exception {
        Map<String, SqlQuery> statements = goldenStatements(activeRead(true));

        for (String name : KEEP_THE_ENTITY_TABLE) {
            assertThat(StreamSqlIndexArmsTest.digest(statements.get(name))).as(name).isEqualTo(ACTIVE.get(name));
        }
        for (String name : OLD.keySet()) {
            if (KEEP_THE_ENTITY_TABLE.contains(name)) continue;
            assertThat(statements.get(name).sql()).as(name).contains("FROM lake.main.general_orders_events")
                    .contains("FROM lake.main.general_payments_events").contains("metadata.entities.order");
        }
    }

    // ------------------------------------------------------------------ parity on a mixed fixture

    static final String MIXED_SCHEMA = "{\"fields\":{\"status\":\"VARCHAR\",\"typeId\":\"VARCHAR\",\"keyText\":\"VARCHAR\"},"
            + "\"entities\":{\"order\":\"VARCHAR\",\"payment\":\"VARCHAR\",\"customer\":\"VARCHAR\"},"
            + "\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String M1 = "00000000000000d1";
    static final String M2 = "00000000000000d2";
    static final String M0 = "00000000000000d0";
    static final StreamDimension STATUS = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
    static final StreamDimension TYPE = new StreamDimension(StreamDimension.Kind.HEADER, "__TypeId__");
    static final StreamDimension KEY = new StreamDimension(StreamDimension.Kind.KEY, null);
    static final Map<String, Integer> BUCKETS = Map.of("order", 256, "payment", 16, "customer", 64);

    static Map<StreamDimension, String> mixedMembers() {
        Map<StreamDimension, String> m = new LinkedHashMap<>();
        m.put(STATUS, IndexRead.fieldMember("status"));
        m.put(TYPE, IndexRead.fieldMember("typeId"));
        m.put(KEY, IndexRead.fieldMember("keyText"));
        return m;
    }

    static Stream<Arguments> lanesReads() {
        return Stream.of(
                Arguments.of("lanes, members", new IndexRead(List.of(M1, M2), mixedMembers(), List.of(), true, false)),
                Arguments.of("lanes only", new IndexRead(List.of(M1, M2), Map.of(), List.of(), true, false)),
                Arguments.of("lanes, one stamp, entity types", new IndexRead(List.of(M1), Map.of(), List.of("order", "payment"),
                        true, false)));
    }

    /** As in StreamSqlIndexEntityTest: single quotes for double quotes; a null stamp is left out. */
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

    static String[] e(String... typeIdPairs) {
        return typeIdPairs;
    }

    /**
     * One general row of {@code shop.<topic>} and the entity rows the router wrote for it ({@code type, id} pairs), all
     * with the same metadata (spec 5.6). Entity rows carry the matcher's label as message_type ("&lt;type&gt;-label"); the
     * general row has none, so a statement reading messageType from the general table would show.
     */
    void put(String topic, int partition, long offset, int second, int recordedMs, String key, String value, String metadata,
             String[] entities, String... headers) throws Exception {
        StringBuilder h = new StringBuilder("[");
        for (int i = 0; i < headers.length; i += 2) h.append(i > 0 ? ", " : "").append("{'key': ?, 'value': ?}");
        h.append(']');
        Instant ts = T0.plusSeconds(second);
        Instant recorded = ts.plusMillis(recordedMs);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_shop_" + topic
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, ?, ?, ?, ?, ?, from_json(?, '" + MIXED_SCHEMA + "')::VARIANT, " + h + ", NULL)")) {
            ps.setTimestamp(1, Timestamp.from(recorded));
            ps.setLong(2, offset);
            ps.setInt(3, partition);
            ps.setTimestamp(4, Timestamp.from(ts));
            ps.setBytes(5, key.getBytes(StandardCharsets.UTF_8));
            ps.setBytes(6, value.getBytes(StandardCharsets.UTF_8));
            ps.setString(7, metadata);
            int p = 8;
            for (String x : headers) ps.setString(p++, x);
            ps.executeUpdate();
        }
        for (int i = 0; i < entities.length; i += 2) {
            String type = entities[i], id = entities[i + 1];
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.entity_" + type + " (recorded_at,"
                    + " entity_id, bucket, message_type, topic, kafka_offset, kafka_partition, kafka_timestamp, kafka_key,"
                    + " kafka_value, metadata, headers) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, from_json(?, '" + MIXED_SCHEMA
                    + "')::VARIANT, " + h + ")")) {
                ps.setTimestamp(1, Timestamp.from(recorded));
                ps.setString(2, id);
                ps.setInt(3, MessageRouter.computeBucket(type, id, BUCKETS.get(type)));
                ps.setString(4, type + "-label");
                ps.setString(5, "shop." + topic);
                ps.setLong(6, offset);
                ps.setInt(7, partition);
                ps.setTimestamp(8, Timestamp.from(ts));
                ps.setBytes(9, key.getBytes(StandardCharsets.UTF_8));
                ps.setBytes(10, value.getBytes(StandardCharsets.UTF_8));
                ps.setString(11, metadata);
                int p = 12;
                for (String x : headers) ps.setString(p++, x);
                ps.executeUpdate();
            }
        }
    }

    /**
     * Rows of every kind the arms route, for lanes of order and payment. Rows of arm I (compatible stamp, nothing skipped)
     * carry entities that agree with the entity tables; every other row carries ids ("LIE…") no entity table has, so only
     * a wrong arm would show them. Each message's entity rows carry its metadata.
     */
    void mixedFixture() throws Exception {
        for (String t : List.of("shop.orders", "shop.payments")) {
            DuckDBTestSupport.createGeneralCassetteTable(conn, t);
            DuckDBTestSupport.variantMetadata(conn, "lake.main.general_" + t.replace('.', '_'));
        }
        for (String type : List.of("payment", "customer")) {
            DuckDBTestSupport.createEntityTable(conn, type);
            DuckDBTestSupport.variantMetadata(conn, "lake.main.entity_" + type);
        }
        // arm I under M1: order and customer
        put("orders", 0, 1, 5, 5, "k1", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','typeId':'Order','keyText':'k1'}", "{'order':'o-1','customer':'c-1'}"),
                e("order", "o-1", "customer", "c-1"), "__TypeId__", "Order");
        // arm I under M2 (a second compatible stamp): order and payment
        put("orders", 1, 2, 5, 5, "k2", "{\"status\":\"OPEN\"}",
                md(M2, "{'status':'OPEN','keyText':'k2'}", "{'order':'o-2','payment':'p-1'}"), e("order", "o-2", "payment", "p-1"));
        // arm I, routed nowhere
        put("orders", 0, 3, 10, 5, "k3", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','typeId':'Payment','keyText':'k3'}", "{}"), e(), "__TypeId__", "Payment");
        // incompatible stamp: the metadata lies, the entity row says o-1
        put("orders", 0, 4, 20, 5, "k4", "{\"status\":\"OPEN\"}",
                md(M0, "{'status':'LIE4','keyText':'LIE4'}", "{'order':'LIE4','payment':'LIE4'}"), e("order", "o-1"),
                "__TypeId__", "Order");
        // NULL metadata (pre-feature): the entity row says o-3
        put("orders", 1, 5, 20, 5, "k5", "{\"status\":\"LIVE\"}", null, e("order", "o-3"));
        // NULL metadata, routed nowhere
        put("orders", 0, 6, 30, 5, "k6", "{\"status\":\"CLOSED\"}", null, e());
        // compatible stamp but something skipped: arm F; the metadata lies, the rows say o-1 and p-2
        put("orders", 0, 7, 30, 5, "k7", "{\"status\":{\"o\":1}}",
                md(M1, "{'keyText':'LIE7'}", "{'order':'LIE7'}", "status"), e("order", "o-1", "payment", "p-2"),
                "__TypeId__", "Order");
        // metadata without a stamp: arm F; the row says o-2
        put("orders", 1, 8, 40, 5, "k8", "{\"status\":\"OPEN\"}", md(null, "{'keyText':'LIE8'}", "{'order':'LIE8'}"),
                e("order", "o-2"));
        // an older duplicate delivery of offset 1 without metadata, routed alike (both entity rows written again)
        put("orders", 0, 1, 5, 1, "k1", "{\"status\":\"LIVE\"}", null, e("order", "o-1", "customer", "c-1"),
                "__TypeId__", "Order");
        // arm I: order and payment
        put("orders", 0, 9, 45, 5, "k9", "{\"status\":\"CLOSED\"}",
                md(M1, "{'status':'CLOSED','typeId':'Order','keyText':'k9'}", "{'order':'o-1','payment':'p-2'}"),
                e("order", "o-1", "payment", "p-2"), "__TypeId__", "Order");
        // arm I, metadata without an order id (payment only)
        put("orders", 1, 10, 50, 5, "k10", "{\"status\":\"OPEN\"}",
                md(M1, "{'status':'OPEN','keyText':'k10'}", "{'payment':'p-3'}"), e("payment", "p-3"));
        // a duplicate delivery whose copies are both indexed and agree
        for (int ms : new int[]{2, 7}) {
            put("orders", 0, 11, 55, ms, "k11", "{\"status\":\"LIVE\"}",
                    md(M2, "{'status':'LIVE','keyText':'k11'}", "{'order':'o-4'}"), e("order", "o-4"));
        }
        // the payments topic: same instant and offset as orders' offset 1
        put("payments", 0, 1, 5, 5, "k1", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','typeId':'Payment','keyText':'k1'}", "{'payment':'p-1','order':'o-1'}"),
                e("payment", "p-1", "order", "o-1"), "__TypeId__", "Payment");
        put("payments", 0, 2, 15, 5, "kp2", "{\"status\":\"OPEN\"}", null, e("payment", "p-2", "customer", "c-1"));
        put("payments", 0, 3, 50, 5, "kp3", "{\"status\":\"OPEN\"}",
                md(M2, "{'status':'OPEN','keyText':'kp3'}", "{'payment':'p-2'}"), e("payment", "p-2"));
        put("payments", 1, 4, 3599, 5, "kp4", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','keyText':'kp4'}", "{'customer':'c-2'}"), e("customer", "c-2"));
    }

    static ResolvedSource shopLanes(String type) {
        return ResolvedSource.ofTopics(List.of("shop.orders", "shop.payments"), Map.of()).withFilterBuckets(BUCKETS)
                .withEntityLanes(new ResolvedSource.EntityLanes(type, "lake.main.entity_" + type));
    }

    record Request(String name, String lanesBy, String colourBy, String[] filters, String[] pinned) {
        Request(String name, String lanesBy, String colourBy, String... filters) {
            this(name, lanesBy, colourBy, filters, null);
        }

        /** The entity type of the lanes or colour. */
        String type() {
            String dim = lanesBy.startsWith("entity:") ? lanesBy : colourBy;
            return dim.substring("entity:".length());
        }

        @Override
        public String toString() {
            return name;
        }
    }

    static List<Request> requests() {
        return List.of(
                new Request("order lanes", "entity:order", null),
                new Request("payment lanes", "entity:payment", null),
                new Request("order lanes, json colour", "entity:order", "json:$.status"),
                new Request("order colour, topic lanes", "topic", "entity:order"),
                new Request("payment colour, header lanes", "header:__TypeId__", "entity:payment"),
                new Request("order lanes, partition colour, pinned", "entity:order", "partition", new String[0],
                        new String[]{"o-3", "o-9"}),
                new Request("with json, header and key filters", "entity:order", "json:$.status",
                        "only:json:$.status:LIVE", "only:json:$.status:OPEN", "hide:header:__TypeId__:Payment", "hide:key:k3"),
                new Request("(none) values of substituted dims", "entity:order", null,
                        "only:header:__TypeId__:(none)", "only:json:$.status:LIVE", "only:json:$.status:(none)"),
                new Request("same-type entity filters", "entity:order", "topic", "only:entity:order:o-1",
                        "only:entity:order:o-2", "hide:entity:order:o-2"),
                new Request("same-type (none) only", "entity:order", null, "only:entity:order:(none)"),
                new Request("other types' entity filters", "entity:order", null, "only:entity:payment:p-2",
                        "hide:entity:customer:c-1"),
                new Request("other type (none) filter", "entity:payment", "json:$.status", "only:entity:order:(none)"),
                new Request("partition and topic filters", "entity:order", null, "only:partition:0", "hide:topic:shop.payments"));
    }

    static Stream<Arguments> parity() {
        List<Arguments> out = new ArrayList<>();
        lanesReads().forEach(read -> {
            for (Request r : requests()) out.add(Arguments.of(read.get()[0], read.get()[1], r));
        });
        return out.stream();
    }

    static StreamQuery shopQuery(Request r) {
        return StreamQuery.of("shop.orders,shop.payments", null, null, r.lanesBy(), r.colourBy(), r.filters(), r.pinned(),
                null, T0, T1);
    }

    /** Density (both steps), values over every dimension and unattributed agree with and without {@code read}. */
    void assertParity(IndexRead read, StreamQuery query, String type) throws Exception {
        ResolvedSource lanes = shopLanes(type);
        for (long step : new long[]{60, 3600}) {
            assertThat(run(sql.density(lanes, query, step, T0, T1, read))).as("density %ds", step)
                    .isEqualTo(run(sql.density(lanes, query, step, T0, T1)));
        }
        StreamDimension entity = new StreamDimension(StreamDimension.Kind.ENTITY, type);
        for (StreamDimension dim : List.of(entity, STATUS, TYPE, KEY, StreamDimension.TOPIC)) {
            assertThat(run(sql.values(lanes, dim, query.serverFilters(), null, 100, T0, T1, read))).as("values %s", dim)
                    .isEqualTo(run(sql.values(lanes, dim, query.serverFilters(), null, 100, T0, T1)));
        }
        assertThat(run(sql.unattributed(lanes, T0, T1, read))).as("unattributed")
                .isEqualTo(run(sql.unattributed(lanes, T0, T1)));
    }

    @ParameterizedTest(name = "{0} / {2}")
    @MethodSource("parity")
    void anActiveLanesRead_returnsTodaysDensityValuesAndUnattributed(String readName, IndexRead read, Request r)
            throws Exception {
        mixedFixture();
        assertParity(read, shopQuery(r), r.type());
    }

    /** The matrix is not vacuous: lanes come from both arms, and calling the incompatible stamp compatible would show. */
    @Test
    void theMixedFixtureExercisesBothArms() throws Exception {
        mixedFixture();
        IndexRead lanes = new IndexRead(List.of(M1, M2), Map.of(), List.of(), true, false);
        StreamDimension order = new StreamDimension(StreamDimension.Kind.ENTITY, "order");
        // o-1: arm I (orders 1 and 9, payments 1) plus arm F (orders 1's older copy, 4 and 7)
        assertThat(run(sql.values(shopLanes("order"), order, List.of(), null, 100, T0, T1, lanes)))
                .contains(Map.of("v", "o-1", "n", 6L), Map.of("v", "o-4", "n", 2L));
        IndexRead lying = new IndexRead(List.of(M0, M1, M2), Map.of(), List.of(), true, false);
        assertThat(run(sql.values(shopLanes("order"), order, List.of(), null, 100, T0, T1, lying)))
                .extracting(r -> r.get("v")).contains("LIE4");
        assertThat(run(sql.unattributed(shopLanes("order"), T0, T1, lanes)).getFirst().get("n"))
                .as("orders 3, 6 and 10, payments 2, 3 and 4").isEqualTo(6L);
    }

    /** Colour by messageType reads the entity rows' labels; with lanesFromGeneral it still does, so it agrees. */
    @Test
    void messageTypeColour_keepsTheEntityTablesLabels() throws Exception {
        mixedFixture();
        IndexRead lanes = new IndexRead(List.of(M1, M2), Map.of(), List.of(), true, false);
        StreamQuery query = shopQuery(new Request("", "entity:order", "messageType"));
        List<Map<String, Object>> rows = run(sql.density(shopLanes("order"), query, 3600, T0, T1, lanes));
        assertThat(rows).isEqualTo(run(sql.density(shopLanes("order"), query, 3600, T0, T1)));
        assertThat(rows).extracting(r -> r.get("colour")).containsOnly("order-label");
    }

    // ------------------------------------------------------------------ erasure and retention keep the arms in agreement

    CassetteLifecycleService lifecycle() throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        writeChannel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        writeChannel.start();
        return new CassetteLifecycleService(conn, props, new ConfigRepository(conn, props), Optional.empty(), null,
                new ObjectMapper(), new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn)),
                writeChannel);
    }

    /**
     * A message routed to order and payment (orders 9, payments 1): erasing order o-1 clears the metadata of its general
     * row and of its payment row (C4 prerequisite), so payment lanes/colour/unattributed still agree: the payment row
     * moves to arm F with its general row out of arm I.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("lanesReads")
    void afterAGdprDeleteOfOneType_theOtherTypesLanesAgree(String readName, IndexRead read) throws Exception {
        mixedFixture();
        lifecycle().deleteEntityFromCassette("order", "o-1");

        for (Request r : List.of(new Request("", "entity:payment", null), new Request("", "topic", "entity:payment"),
                new Request("", "entity:payment", "json:$.status", "only:json:$.status:CLOSED"))) {
            assertParity(read, shopQuery(r), "payment");
        }
        assertParity(read, shopQuery(new Request("", "entity:order", null)), "order");
        StreamDimension payment = new StreamDimension(StreamDimension.Kind.ENTITY, "payment");
        assertThat(run(sql.values(shopLanes("payment"), payment, List.of(), null, 100, T0, T1, read)))
                .as("payments 1 and orders 9 still count").contains(Map.of("v", "p-1", "n", 2L), Map.of("v", "p-2", "n", 4L));
    }

    @ParameterizedTest(name = "{0} / {2}")
    @MethodSource("parity")
    void afterEntityRetentionShorterThanTheTopics_theLanesParityHolds(String readName, IndexRead read, Request r)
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

        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE topic = 'shop.orders' AND kafka_offset = 2")).as("past the cutoff").isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment WHERE topic = 'shop.orders' AND kafka_offset = 2"
                + " AND metadata IS NULL")).as("its payment row was scrubbed").isOne();
        assertParity(read, shopQuery(r), r.type());
    }

    /**
     * The defaults: topics keep 90 days, entity types 365. Run 90 days and 30 s after T0, so the topics' cutoff falls
     * inside the fixture: older general rows are deleted, their entity rows stay (with their metadata cleared), and a
     * window over both sides of the cutoff still gives today's results.
     */
    @ParameterizedTest(name = "{0} / {2}")
    @MethodSource("parity")
    void afterTopicRetentionWithTheDefaults_theLanesParityHolds_overAWindowOlderThanTheCutoff(String readName,
                                                                                            IndexRead read, Request r)
            throws Exception {
        mixedFixture();
        for (String type : List.of("order", "payment", "customer")) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO entity_type_configs (entity_type, bucket_count, retention_days) VALUES (?, 256, 365)")) {
                ps.setString(1, type);
                ps.executeUpdate();
            }
        }
        for (String topic : List.of("orders.events", "shop.orders", "shop.payments")) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO topic_configs (topic, mode, retention_days) VALUES (?, 'both', 90)")) {
                ps.setString(1, topic);
                ps.executeUpdate();
            }
        }
        Instant cutoff = T0.plusSeconds(30);
        retentionConn = ((DuckDBConnection) conn).duplicate();
        RetentionService retention = new RetentionService(conn, retentionConn,
                new ConfigRepository(conn, new JoxetteProperties()), new JoxetteProperties(),
                new JoxetteMetrics(new SimpleMeterRegistry()),
                new CompactionLockManager(conn, new JoxetteProperties(), DuckDBTestSupport.newInstanceRegistry(conn)),
                Clock.fixed(cutoff.plus(Duration.ofDays(90)), ZoneOffset.UTC));
        retention.executeRun(retention.beginRun(TriggerSource.MANUAL).id());

        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders WHERE recorded_at < TIMESTAMPTZ '" + cutoff
                + "'")).as("old general rows deleted").isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE topic = 'shop.orders' AND kafka_offset = 1"))
                .as("their entity rows stay").isEqualTo(2);
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE topic LIKE 'shop.%'"
                + " AND recorded_at < TIMESTAMPTZ '" + cutoff + "' AND metadata IS NOT NULL")).isZero();
        assertParity(read, shopQuery(r), r.type());
    }

    /** A topic truncate keeps the entity rows; their metadata is cleared, so entity lanes still give today's results. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("lanesReads")
    void afterATopicTruncate_theLanesParityHolds(String readName, IndexRead read) throws Exception {
        mixedFixture();
        lifecycle().truncateTopicCassette("shop.orders");

        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders")).isZero();
        for (Request r : requests()) assertParity(read, shopQuery(r), r.type());
        StreamDimension order = new StreamDimension(StreamDimension.Kind.ENTITY, "order");
        assertThat(run(sql.values(shopLanes("order"), order, List.of(), null, 100, T0, T1, read)))
                .as("the truncated topic's messages still count").contains(Map.of("v", "o-1", "n", 6L));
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

    long count(String sql) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /**
     * Accepted divergence (spec 8.3, per-copy semantics): copies of one message routed differently. Lanes agree, since
     * an entity row exists per routed copy in both reads; {@code unattributed} doesn't: arm I counts the copy without an
     * id, today's probe finds the other copy's entity row at the same position and counts neither.
     */
    @Test
    void copiesRoutedDifferently_lanesAgree_unattributedCountsTheUnroutedCopy() throws Exception {
        mixedFixture();
        put("orders", 0, 20, 60, 1, "k20", "{\"status\":\"LIVE\"}",
                md(M1, "{'status':'LIVE','keyText':'k20'}", "{'order':'o-5'}"), e("order", "o-5"));
        put("orders", 0, 20, 60, 9, "k20", "{\"status\":\"LIVE\"}",
                md(M2, "{'status':'LIVE','keyText':'k20'}", "{}"), e());   // redelivered after the matcher was removed
        IndexRead lanes = new IndexRead(List.of(M1, M2), Map.of(), List.of(), true, false);
        StreamQuery query = shopQuery(new Request("", "entity:order", null));

        assertThat(run(sql.density(shopLanes("order"), query, 3600, T0, T1, lanes)))
                .isEqualTo(run(sql.density(shopLanes("order"), query, 3600, T0, T1)));
        long indexed = (Long) run(sql.unattributed(shopLanes("order"), T0, T1, lanes)).getFirst().get("n");
        long today = (Long) run(sql.unattributed(shopLanes("order"), T0, T1)).getFirst().get("n");
        assertThat(indexed).isEqualTo(today + 1);
    }

    // ------------------------------------------------------------------ binding

    @ParameterizedTest
    @ValueSource(strings = {"density", "values", "unattributed"})
    void everyTopicAndStampIsBound(String statement) {
        String evil = "x') OR 1=1 --";
        IndexRead read = new IndexRead(List.of(evil), Map.of(), List.of(), true, false);
        ResolvedSource lanes = shopLanes("order");
        StreamQuery query = shopQuery(new Request("", "entity:order", null, "only:entity:order:" + evil));
        SqlQuery q = switch (statement) {
            case "density" -> sql.density(lanes, query, 60, T0, T1, read);
            case "values" -> sql.values(lanes, new StreamDimension(StreamDimension.Kind.ENTITY, "order"),
                    query.serverFilters(), evil, 10, T0, T1, read);
            default -> sql.unattributed(lanes, T0, T1, read);
        };
        assertThat(q.sql()).doesNotContain(evil).doesNotContain("shop.orders").doesNotContain("shop.payments")
                .contains("lake.main.general_shop_orders").contains("metadata.entities.order")
                .contains("lake.main.entity_order");
        assertThat(q.params()).contains(evil, "shop.orders", "shop.payments");
    }
}
