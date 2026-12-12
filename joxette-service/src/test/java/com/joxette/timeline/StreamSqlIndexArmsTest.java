package com.joxette.timeline;

import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Spec 8.2: with an active {@link IndexRead} each base select of the {@code src} CTE is arm I (compatible stamp, nothing
 * skipped: substituted dimensions read {@code metadata.fields}) UNION ALL arm F (every other row, decoded as today).
 * Without one the statements are byte for byte what they were; with one the results are exactly the same.
 */
class StreamSqlIndexArmsTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-07T11:00:00Z");
    static final String SCHEMA = "{\"fields\":{\"status\":\"VARCHAR\",\"sportId\":\"BIGINT\",\"live\":\"BOOLEAN\","
            + "\"typeId\":\"VARCHAR\",\"keyText\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String S1 = "00000000000000a1";
    static final String S2 = "00000000000000a2";
    static final String S0 = "00000000000000a0";
    static final StreamDimension STATUS = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
    static final StreamDimension SPORT = new StreamDimension(StreamDimension.Kind.JSON, "$.sportId");
    static final StreamDimension LIVE = new StreamDimension(StreamDimension.Kind.JSON, "$.live");
    static final StreamDimension TYPE = new StreamDimension(StreamDimension.Kind.HEADER, "__TypeId__");
    static final StreamDimension KEY = new StreamDimension(StreamDimension.Kind.KEY, null);
    static final Map<StreamDimension, String> ALL_MEMBERS = members();
    static final IndexRead READ = new IndexRead(List.of(S1), ALL_MEMBERS, List.of(), false, false);
    static final IndexRead FULL = new IndexRead(List.of(S1, S2), ALL_MEMBERS, List.of(), false, false);
    /** {@link #FULL} with sportId declared {@code long}: its only-filters also get the typed equality. */
    static final IndexRead TYPED = new IndexRead(List.of(S1, S2), ALL_MEMBERS, List.of(), false, false,
            java.util.Set.of(IndexRead.fieldMember("sportId")));
    static final IndexRead STATUS_ONLY = new IndexRead(List.of(S1, S2), Map.of(STATUS, IndexRead.fieldMember("status")),
            List.of(), false, false);
    static final byte[] BINARY_KEY = {(byte) 0xff, (byte) 0xfe, 0x00, 0x41};
    static final String BINARY_KEY_TEXT = Base64.getEncoder().encodeToString(BINARY_KEY);
    static final int PAGE = 3;

    Connection conn;
    final StreamSql sql = new StreamSql();
    final ResolvedSource feed = ResolvedSource.ofTopics(List.of("feed"), Map.of("feed", false));

    static Map<StreamDimension, String> members() {
        Map<StreamDimension, String> m = new LinkedHashMap<>();
        m.put(STATUS, IndexRead.fieldMember("status"));
        m.put(SPORT, IndexRead.fieldMember("sportId"));
        m.put(LIVE, IndexRead.fieldMember("live"));
        m.put(TYPE, IndexRead.fieldMember("typeId"));
        m.put(KEY, IndexRead.fieldMember("keyText"));
        return m;
    }

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        for (String topic : List.of("feed", "aux")) {
            DuckDBTestSupport.createGeneralCassetteTable(conn, topic);
            DuckDBTestSupport.variantMetadata(conn, "lake.main.general_" + topic);
        }
        DuckDBTestSupport.createEntityTable(conn, "order");
        DuckDBTestSupport.variantMetadata(conn, "lake.main.entity_order");
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    // ------------------------------------------------------------------ fixture

    /** {@code {"fields":<fields>,"stamp":…,"skipped":[…]}} with single quotes for double quotes; a null stamp is left out. */
    static String md(String stamp, String fields, String... skipped) {
        StringBuilder sb = new StringBuilder("{\"fields\":").append(fields.replace('\'', '"'));
        if (stamp != null) sb.append(",\"stamp\":\"").append(stamp).append('"');
        if (skipped.length > 0) {
            sb.append(",\"skipped\":[");
            for (int i = 0; i < skipped.length; i++) sb.append(i > 0 ? "," : "").append('"').append(skipped[i]).append('"');
            sb.append(']');
        }
        return sb.append('}').toString();
    }

    /**
     * One general row (and, for {@code feed}, its entity_order row for entity {@code o<offset % 3>}). {@code headers}
     * alternate key, value; {@code metadata} is {@code from_json(…, SCHEMA)::VARIANT} or NULL.
     */
    void put(String topic, int partition, long offset, int second, int recordedMs, byte[] key, String value,
             String metadata, String... headers) throws Exception {
        StringBuilder h = new StringBuilder("[");
        for (int i = 0; i < headers.length; i += 2) h.append(i > 0 ? ", " : "").append("{'key': ?, 'value': ?}");
        h.append(']');
        Instant ts = T0.plusSeconds(second);
        String general = "INSERT INTO lake.main.general_" + topic
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type,"
                + " ix_stamp) VALUES (?, ?, ?, ?, ?, ?, from_json(?, '" + SCHEMA + "')::VARIANT, " + h + ", NULL, ?)";
        try (PreparedStatement ps = conn.prepareStatement(general)) {
            int p = bindCommon(ps, ts, recordedMs, offset, partition, key, value, metadata);
            for (String s : headers) ps.setString(p++, s);
            ps.setString(p, DuckDBTestSupport.ixStampOf(metadata));   // as the writer sets it
            ps.executeUpdate();
        }
        if (!topic.equals("feed")) return;
        String id = "o" + (offset % 3);
        String entity = "INSERT INTO lake.main.entity_order"
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers,"
                + " entity_id, bucket, message_type, topic)"
                + " VALUES (?, ?, ?, ?, ?, ?, from_json(?, '" + SCHEMA + "')::VARIANT, " + h + ", ?, ?, NULL, 'feed')";
        try (PreparedStatement ps = conn.prepareStatement(entity)) {
            int p = bindCommon(ps, ts, recordedMs, offset, partition, key, value, metadata);
            for (String s : headers) ps.setString(p++, s);
            ps.setString(p++, id);
            ps.setInt(p, MessageRouter.computeBucket("order", id, 256));
            ps.executeUpdate();
        }
    }

    private static int bindCommon(PreparedStatement ps, Instant ts, int recordedMs, long offset, int partition, byte[] key,
                                  String value, String metadata) throws Exception {
        ps.setTimestamp(1, Timestamp.from(ts.plusMillis(recordedMs)));
        ps.setLong(2, offset);
        ps.setInt(3, partition);
        ps.setTimestamp(4, Timestamp.from(ts));
        ps.setBytes(5, key);
        ps.setBytes(6, value == null ? null : value.getBytes(StandardCharsets.UTF_8));
        ps.setString(7, metadata);
        return 8;
    }

    static byte[] k(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Every kind of row the arms must route. Rows with a compatible stamp and nothing skipped carry faithful copies (the A8
     * rule), so both arms read the same values; every other row carries lies ("LIE…") that only a wrong arm would show.
     */
    void mixedFixture() throws Exception {
        // arm I, compatible S1, every field faithful
        put("feed", 0, 1, 5, 5, k("k1"), "{\"status\":\"LIVE\",\"sportId\":10,\"live\":true}",
                md(S1, "{'status':'LIVE','sportId':10,'live':true,'typeId':'Order','keyText':'k1'}"), "__TypeId__", "Order");
        // arm I under the second compatible stamp; missing status, missing header
        put("feed", 1, 2, 5, 5, k("k2"), "{\"sportId\":20}", md(S2, "{'sportId':20,'keyText':'k2'}"));
        // same instant as offset 1, other partition: NULL metadata (pre-feature row), duplicate header keys
        put("feed", 1, 3, 5, 5, k("k3"), "{\"status\":\"OPEN\",\"sportId\":30,\"live\":false}", null,
                "__TypeId__", "Payment", "__TypeId__", "Order");
        // incompatible stamp: lies
        put("feed", 0, 4, 20, 5, k("k4"), "{\"status\":\"OPEN\"}",
                md(S0, "{'status':'LIE0','sportId':99,'typeId':'LIE0','keyText':'LIE0'}"), "__TypeId__", "Order");
        // skipped: non-scalar status and a coerced sportId; the other members lie
        put("feed", 0, 5, 20, 5, k("k5"), "{\"status\":{\"o\":1},\"sportId\":\"05\"}",
                md(S1, "{'sportId':5,'typeId':'LIE5','keyText':'LIE5'}", "status", "sportId"), "__TypeId__", "Order");
        // empty string, zero and false, faithfully indexed
        put("feed", 0, 6, 40, 5, k("k1"), "{\"status\":\"\",\"sportId\":0,\"live\":false}",
                md(S1, "{'status':'','sportId':0,'live':false,'typeId':'','keyText':'k1'}"), "__TypeId__", "");
        // JSON null status: absent in the index
        put("feed", 1, 7, 40, 5, k("k7"), "{\"status\":null,\"sportId\":-3}", md(S1, "{'sportId':-3,'keyText':'k7'}"));
        // not JSON: the value fields are skipped (INVALID); the rest lies
        put("feed", 0, 8, 60, 5, k("k8"), "not json at all",
                md(S1, "{'status':'LIE8','typeId':'LIE8','keyText':'LIE8'}", "status", "sportId", "live"), "__TypeId__", "Order");
        // not JSON, no metadata
        put("feed", 1, 9, 60, 5, k("k9"), "{broken", null);
        // NULL value: value fields absent; binary key indexed as KEY_TEXT reads it (base64)
        put("feed", 0, 10, 61, 5, BINARY_KEY, null, md(S1, "{'typeId':'Order','keyText':'" + BINARY_KEY_TEXT + "'}"),
                "__TypeId__", "Order", "__TypeId__", "Other");
        // binary key, no metadata
        put("feed", 1, 11, 61, 5, BINARY_KEY, "{\"status\":\"LIVE\"}", null, "__TypeId__", "Payment");
        // metadata without a stamp: lies, decoded
        put("feed", 0, 12, 62, 5, k("k12"), "{\"status\":\"OPEN\",\"live\":true}",
                md(null, "{'status':'LIE12','live':false,'typeId':'LIE12','keyText':'LIE12'}"), "__TypeId__", "Payment");
        // a duplicate delivery of offset 1: the older copy has no metadata, the newer one is indexed
        put("feed", 0, 1, 5, 1, k("k1"), "{\"status\":\"LIVE\",\"sportId\":10,\"live\":true}", null, "__TypeId__", "Order");
        // a duplicate of offset 12 indexed under S2, newer than the unstamped one
        put("feed", 0, 12, 62, 9, k("k12"), "{\"status\":\"OPEN\",\"live\":true}",
                md(S2, "{'status':'OPEN','live':true,'typeId':'Payment','keyText':'k12'}"), "__TypeId__", "Payment");
        // the second topic: indexed and not, ties with feed's instants
        put("aux", 0, 1, 5, 5, k("k1"), "{\"status\":\"LIVE\",\"sportId\":10}",
                md(S1, "{'status':'LIVE','sportId':10,'typeId':'Order','keyText':'k1'}"), "__TypeId__", "Order");
        put("aux", 0, 2, 40, 5, k("a2"), "{\"status\":\"CLOSED\",\"sportId\":10}", null);
        put("aux", 0, 3, 3599, 5, k("a3"), "{\"status\":\"CLOSED\",\"live\":true}",
                md(S2, "{'status':'CLOSED','live':true,'keyText':'a3'}"));
    }

    // ------------------------------------------------------------------ helpers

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

    /** Every events page of {@code PAGE} rows, each read with {@code PAGE + 1} and resumed from its last row's cursor. */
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

    static StreamQuery q(String lanesBy, String colourBy, String[] filters, String[] dims) {
        return StreamQuery.of("feed,aux", null, null, lanesBy, colourBy, filters, null, dims, T0, T1);
    }

    static StreamQuery q(String lanesBy, String... filters) {
        return q(lanesBy, null, filters.length == 0 ? null : filters, null);
    }

    // ------------------------------------------------------------------ byte for byte without an index read

    /**
     * Digests (SHA-256 of the SQL, a NUL, then the parameter list's toString) captured from StreamSql at 51fd4d2, before
     * the arms existed. The case names say what each statement covers. The events digests are the late-fetch statements
     * (the earlier ones are reproduced by {@link StreamSql#withWideEvents()}).
     */
    static final Map<String, String> GOLDEN = Map.ofEntries(
            Map.entry("density topics, every filter kind, pinned", "b478326bc60c9e1a90016bb175cf0d8b7229cff33ecb272a337e63859e97990a"),
            Map.entry("density entity lanes", "0177f20efd14e0e6fc989006d9a7bf870616fa53546af94d59e669c63fcbb3c4"),
            Map.entry("density entity source", "c2edcc3fd8376863888a3ead20ca90bec2f24de76b33fbe5a312dbbfc799cd0c"),
            Map.entry("density entity type source", "20eec33a2364d86e5f82b09fe9040e54da80751e41277391266ef7838cbc4a42"),
            Map.entry("events topics, dims, json find, cursor", "2d88cd4220a9154017a322fb20cf469eac878add896467933fa6b6274b400e2d"),
            Map.entry("events topics, key find, raw", "bdd315af2e4ce5b7638c517e2e241c81e9a4f20e02accb9a91b84316276763df"),
            Map.entry("events topics, entity find", "d667ffd0af2a3401ecd02f73ae349c6679592da07316267a8fabeea0b7c87cdf"),
            Map.entry("events entity lanes, text find, entity cursor", "00e05bd126b613e1359a9af0b3a7f7f3dd7ba3218740652030b160d149e356fe"),
            Map.entry("events entity source", "ae9075398bbecb60cc32dc6acea2f9c652b3e7864f48620aec4550d8688280cf"),
            Map.entry("events entity type source", "06d128a12a710eb7d69c0d4151660009321f1785f5ab2816d31d9a37057d7ff5"),
            Map.entry("values topics json", "da0e3977e6b4c387b46472f3f18078f6c4f4c478c53bbded429d62399d6c44d0"),
            Map.entry("values entity source header", "fc74d78255bb660d3d534964f018d2d924e3b9eafa6cff0fea765ec3d5fe440c"),
            Map.entry("values entity type key-free", "d472f0a9ef290fd4534a765e770e5a958428ee3572396e8ade77fde9d539c713"),
            Map.entry("unattributed", "cf331c1b756b1e26726deed7d9f0fcfa76bdd9748b701609b164e7af0057b782"),
            Map.entry("record", "e814c1dd1b3a203ad25ef51e0236c72caee41d369e7644ebb961be6a121bb15b"),
            Map.entry("range entity", "43e05df30999a8d8f0e0a29f39349620ae9e50e347d2cd422dd1ce6e886a9dd8"),
            Map.entry("fields sample", "c361549c30bd52fa80b714ddd52425568afae205a6de0848238b49296034301e"),
            Map.entry("header keys", "0bbd6bb91e65179243146c24a615351aaf836c70c9b15947da05d088f1860ec3"));

    /** The golden statements, built with {@code index} (null: the overloads without one). */
    static Map<String, SqlQuery> goldenStatements(IndexRead index) {
        StreamSql sql = new StreamSql();
        ResolvedSource topics = ResolvedSource.ofTopics(List.of("orders.events", "payments.events"), Map.of())
                .withFilterBuckets(Map.of("order", 256, "payment", 16));
        ResolvedSource lanes = topics.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        ResolvedSource entity = ResolvedSource.ofEntity("order", "o-1", 256, List.of("orders.events"), Map.of())
                .withFilterBuckets(Map.of("payment", 16));
        ResolvedSource entityType = ResolvedSource.ofEntityType("order", List.of("orders.events"), Map.of())
                .withFilterBuckets(Map.of("payment", 16));
        String[] filters = {"only:json:$.status:LIVE", "only:json:$.status:(none)", "hide:header:__TypeId__:X",
                "only:key:k1", "only:entity:payment:p-1", "hide:entity:payment:p-2", "only:messageType:A"};
        Instant g0 = T0, g1 = T1;
        StreamQuery full = StreamQuery.of("orders.events,payments.events", null, null, "json:$.status", "header:__TypeId__",
                filters, new String[]{"LIVE", "OPEN"}, null, g0, g1);
        StreamQuery dims = StreamQuery.of("orders.events,payments.events", null, null, "topic", "json:$.sportId",
                new String[]{"hide:json:$.status:X"}, null, new String[]{"json:$.status:LIVE", "header:__TypeId__:Order", "key:k1"},
                g0, g1);
        StreamQuery entityLanes = StreamQuery.of("orders.events,payments.events", null, null, "entity:order", "json:$.status",
                new String[]{"only:entity:order:o-1", "hide:json:$.status:X"}, null, null, g0, g1);
        StreamCursor cursor = new StreamCursor(StreamSql.micros(g0.plusSeconds(5)), "orders.events", 1, 7);
        StreamCursor entityCursor = new StreamCursor(StreamSql.micros(g0.plusSeconds(5)), "orders.events", 1, 7, "o-1");
        List<StreamSql.EntityTypeBuckets> findTypes = List.of(new StreamSql.EntityTypeBuckets("order", 256),
                new StreamSql.EntityTypeBuckets("payment", 16));
        boolean old = index == null;
        Map<String, SqlQuery> c = new LinkedHashMap<>();
        c.put("density topics, every filter kind, pinned",
                old ? sql.density(topics, full, 60, g0, g1) : sql.density(topics, full, 60, g0, g1, index));
        c.put("density entity lanes",
                old ? sql.density(lanes, entityLanes, 60, g0, g1) : sql.density(lanes, entityLanes, 60, g0, g1, index));
        c.put("density entity source",
                old ? sql.density(entity, full, 3600, g0, g1) : sql.density(entity, full, 3600, g0, g1, index));
        c.put("density entity type source",
                old ? sql.density(entityType, full, 60, g0, g1) : sql.density(entityType, full, 60, g0, g1, index));
        StreamFind json = StreamFind.parse("json:$.status:LIVE");
        c.put("events topics, dims, json find, cursor", old ? sql.events(topics, dims, cursor, 101, json, findTypes, false)
                : sql.events(topics, dims, cursor, 101, json, findTypes, false, index));
        StreamFind key = StreamFind.parse("key:k1");
        c.put("events topics, key find, raw", old ? sql.events(topics, full, null, 11, key, findTypes)
                : sql.events(topics, full, null, 11, key, findTypes, true, index));
        StreamFind entityFind = StreamFind.parse("entity:o-1");
        c.put("events topics, entity find", old ? sql.events(topics, full, cursor, 11, entityFind, findTypes, true)
                : sql.events(topics, full, cursor, 11, entityFind, findTypes, true, index));
        StreamFind text = StreamFind.parse("text:LIVE");
        c.put("events entity lanes, text find, entity cursor", old ? sql.events(lanes, dims, entityCursor, 11, text, findTypes, false)
                : sql.events(lanes, dims, entityCursor, 11, text, findTypes, false, index));
        c.put("events entity source", old ? sql.events(entity, dims, cursor, 11, entityFind, findTypes, true)
                : sql.events(entity, dims, cursor, 11, entityFind, findTypes, true, index));
        c.put("events entity type source", old ? sql.events(entityType, full, entityCursor, 11, null, List.of(), false)
                : sql.events(entityType, full, entityCursor, 11, null, List.of(), false, index));
        c.put("values topics json", old ? sql.values(topics, STATUS, full.serverFilters(), "LI", 50, g0, g1)
                : sql.values(topics, STATUS, full.serverFilters(), "LI", 50, g0, g1, index));
        c.put("values entity source header", old ? sql.values(entity, TYPE, List.of(), null, 50, g0, g1)
                : sql.values(entity, TYPE, List.of(), null, 50, g0, g1, index));
        c.put("values entity type key-free", old ? sql.values(entityType, StreamDimension.TOPIC, full.serverFilters(), "", 10, g0, g1)
                : sql.values(entityType, StreamDimension.TOPIC, full.serverFilters(), "", 10, g0, g1, index));
        c.put("unattributed", sql.unattributed(lanes, g0, g1));
        c.put("record", sql.record(ResolvedSource.ofTopics(List.of("orders.events"), Map.of()), "orders.events", 1, 7, g0, g1));
        c.put("range entity", sql.range(entity));
        c.put("fields sample", sql.fieldsSample(topics, g0, g1, 500));
        c.put("header keys", sql.headerKeys(entityType, g0, g1, "ty", 20));
        return c;
    }

    static String digest(SqlQuery q) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        md.update(q.sql().getBytes(StandardCharsets.UTF_8));
        md.update((byte) 0);
        md.update(q.params().toString().getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(md.digest());
    }

    static Stream<Arguments> withoutAnIndexRead() {
        IndexRead noStamps = new IndexRead(List.of(), ALL_MEMBERS, List.of(), false, false);
        return Stream.of(Arguments.of("old overloads", null), Arguments.of("IndexRead.NONE", IndexRead.NONE),
                Arguments.of("members but no compatible stamp", noStamps));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("withoutAnIndexRead")
    void withoutACompatibleStamp_everyStatementIsTodaysByteForByte(String name, IndexRead index) throws Exception {
        Map<String, SqlQuery> statements = goldenStatements(index);

        assertThat(statements.keySet()).containsExactlyInAnyOrderElementsOf(GOLDEN.keySet());
        for (Map.Entry<String, SqlQuery> e : statements.entrySet()) {
            assertThat(digest(e.getValue())).as("%s: %s %s", e.getKey(), e.getValue().sql(), e.getValue().params())
                    .isEqualTo(GOLDEN.get(e.getKey()));
        }
    }

    /**
     * Attribution alone (C5): no arms, one scan per table; today's statement plus the row's stamp and entities, which the
     * statement reads off every row (NULL without metadata), with the rows and order of today's.
     */
    @Test
    void attributionAlone_isTodaysStatementPlusTheStampAndEntities_inOneScan() throws Exception {
        mixedFixture();
        IndexRead attribution = new IndexRead(List.of(), Map.of(), List.of(), false, true);
        StreamQuery query = q("partition", null, new String[]{"hide:json:$.status:OPEN"}, new String[]{"key:k1"});
        SqlQuery today = sql.events(feedAndAux(), query, null, 100, null, List.of(), true);
        SqlQuery withIx = sql.events(feedAndAux(), query, null, 100, null, List.of(), true, attribution);

        assertThat(withIx.sql().replace(", CAST(metadata.stamp AS VARCHAR) AS ix_stamp, CAST(metadata.entities AS JSON) AS ix_entities", "")
                .replace(", ix_stamp, ix_entities", "")).isEqualTo(today.sql());
        assertThat(withIx.params()).isEqualTo(today.params());
        assertThat(withIx.sql()).contains("ix_stamp").doesNotContain("NOT COALESCE(");
        List<Map<String, Object>> plain = run(today);
        List<Map<String, Object>> rows = run(withIx);
        assertThat(rows).hasSameSizeAs(plain).isNotEmpty();
        for (int i = 0; i < rows.size(); i++) {
            Map<String, Object> r = new LinkedHashMap<>(rows.get(i));
            Object stamp = r.remove("ix_stamp");
            r.remove("ix_entities");
            assertThat(r).isEqualTo(plain.get(i));
            long offset = ((Number) r.get("kafka_offset")).longValue();
            if (r.get("topic").equals("feed") && (offset == 3 || offset == 9 || offset == 11)) assertThat(stamp).isNull();
        }
        assertThat(rows).extracting(r -> r.get("ix_stamp")).contains(S1);
        // entity lanes and entity sources never select them
        ResolvedSource lanes = feedAndAux().withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        assertThat(sql.events(lanes, query, null, 100, null, List.of(), true, attribution).sql()).doesNotContain("ix_stamp");
    }

    ResolvedSource feedAndAux() {
        return ResolvedSource.ofTopics(List.of("feed", "aux"), Map.of("feed", false, "aux", false));
    }

    // ------------------------------------------------------------------ arms

    @Test
    void armI_readsTheIndex_armF_decodes_andTheArmsPartitionTheRows() throws Exception {
        put("feed", 0, 1, 1, 5, k("k1"), "{\"status\":\"LIVE\"}", md(S1, "{'status':'FROM_INDEX'}"));   // arm I: index wins
        put("feed", 0, 2, 2, 5, k("k2"), "{\"status\":\"OPEN\"}", null);                                // no metadata: decoded
        put("feed", 0, 3, 3, 5, k("k3"), "{\"status\":\"X\"}", md(S1, "{'status':'LIE'}", "status"));   // skipped: decoded
        put("feed", 0, 4, 4, 5, k("k4"), "{\"status\":\"Y\"}", md(S0, "{'status':'LIE2'}"));            // other stamp: decoded
        put("feed", 0, 5, 5, 5, k("k5"), "{\"status\":\"Z\"}", md(null, "{'status':'LIE3'}"));          // no stamp: decoded

        List<Map<String, Object>> values = run(sql.values(feed, STATUS, List.of(), null, 10, T0, T1, READ));

        assertThat(values).extracting(r -> r.get("v")).containsExactlyInAnyOrder("FROM_INDEX", "OPEN", "X", "Y", "Z");
        assertThat(values).extracting(r -> ((Number) r.get("n")).longValue()).containsOnly(1L);
    }

    @Test
    void noRowLandsInBothArmsOrNeither_nullMetadataAndNullStampIncluded() throws Exception {
        mixedFixture();
        ResolvedSource both = ResolvedSource.ofTopics(List.of("feed", "aux"), Map.of());
        long rows = DuckDBTestSupport.countRows(conn, "lake.main.general_feed") + DuckDBTestSupport.countRows(conn, "lake.main.general_aux");

        long densityTotal = run(sql.density(both, q("topic"), 3600, T0, T1, FULL)).stream()
                .mapToLong(r -> ((Number) r.get("n")).longValue()).sum();
        long valuesTotal = run(sql.values(both, STATUS, List.of(), null, 100, T0, T1, FULL)).stream()
                .mapToLong(r -> ((Number) r.get("n")).longValue()).sum();

        assertThat(densityTotal).isEqualTo(rows);
        assertThat(valuesTotal).isEqualTo(rows);
    }

    record Request(String name, String lanesBy, String colourBy, String[] filters, String[] dims, String find) {
        @Override
        public String toString() {
            return name;
        }
    }

    static List<Request> requests() {
        return List.of(
                new Request("lanes json string", "json:$.status", null, null, null, null),
                new Request("lanes json long, colour json boolean", "json:$.sportId", "json:$.live", null, null, null),
                new Request("lanes header (duplicate keys), colour topic", "header:__TypeId__", "topic", null, null, null),
                new Request("only json values (pushed down)", "topic", "json:$.status",
                        new String[]{"only:json:$.status:LIVE", "only:json:$.status:OPEN"}, null, "json:$.status:LIVE"),
                new Request("only json (none)", "partition", null, new String[]{"only:json:$.status:(none)"}, null, null),
                new Request("only json value and (none)", "json:$.sportId", null,
                        new String[]{"only:json:$.status:OPEN", "only:json:$.status:(none)"}, null, null),
                new Request("hide json (none), hide header", "json:$.status", "header:__TypeId__",
                        new String[]{"hide:json:$.status:(none)", "hide:header:__TypeId__:Order"}, null, null),
                new Request("only header, only binary key", "topic", "json:$.live",
                        new String[]{"only:header:__TypeId__:Payment", "only:key:" + BINARY_KEY_TEXT}, null, null),
                new Request("only header (none), hide key", "json:$.status", null,
                        new String[]{"only:header:__TypeId__:(none)", "hide:key:k1"}, null, "key:k2"),
                new Request("only key and long, hide boolean", "header:__TypeId__", "json:$.status",
                        new String[]{"only:key:k1", "only:key:k12", "only:json:$.sportId:10", "hide:json:$.live:false"}, null, null),
                new Request("only boolean, non-substituted filter", "json:$.live", "partition",
                        new String[]{"only:json:$.live:true", "hide:partition:1"}, null, "text:LIVE"),
                new Request("dim chips on substituted dimensions", "topic", "json:$.status", null,
                        new String[]{"json:$.status:LIVE", "header:__TypeId__:Order", "key:k1"}, null),
                new Request("find json long", "json:$.status", null, new String[]{"hide:json:$.status:OPEN"},
                        new String[]{"json:$.sportId:10"}, "json:$.sportId:10"),
                new Request("find key binary", "partition", null, null, null, "key:" + BINARY_KEY_TEXT));
    }

    static Stream<Arguments> parity() {
        List<Arguments> out = new ArrayList<>();
        for (String source : List.of("topics", "entityType", "entity", "entityLanes")) {
            for (Map.Entry<String, IndexRead> read : Map.of("all members", FULL, "status only", STATUS_ONLY,
                    "typed long", TYPED).entrySet()) {
                for (Request r : requests()) out.add(Arguments.of(source, read.getKey(), read.getValue(), r));
            }
        }
        return out.stream();
    }

    @ParameterizedTest(name = "{0} / {1} / {3}")
    @MethodSource("parity")
    void anActiveRead_returnsExactlyTodaysDensityEventsAndValues(String source, String readName, IndexRead read, Request r)
            throws Exception {
        mixedFixture();
        ResolvedSource topics = ResolvedSource.ofTopics(List.of("feed", "aux"), Map.of());
        ResolvedSource src = switch (source) {
            case "topics" -> topics;
            case "entityType" -> ResolvedSource.ofEntityType("order", List.of("feed"), Map.of());
            case "entity" -> ResolvedSource.ofEntity("order", "o1", 256, List.of("feed"), Map.of());
            default -> topics.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        };
        StreamQuery query = q(r.lanesBy(), r.colourBy(), r.filters(), r.dims());
        StreamFind find = StreamFind.parse(r.find());

        for (long step : new long[]{60, 3600}) {
            assertThat(run(sql.density(src, query, step, T0, T1, read))).as("density %ds", step)
                    .isEqualTo(run(sql.density(src, query, step, T0, T1)));
        }
        for (StreamDimension dim : List.of(query.lanesBy(), STATUS, SPORT, LIVE, TYPE)) {
            List<Map<String, Object>> expected = run(sql.values(src, dim, query.serverFilters(), null, 100, T0, T1));
            assertThat(run(sql.values(src, dim, query.serverFilters(), null, 100, T0, T1, read))).as("values %s", dim)
                    .isEqualTo(expected);
            assertThat(run(sql.values(src, dim, query.serverFilters(), "L", 100, T0, T1, read))).as("values %s prefix", dim)
                    .isEqualTo(run(sql.values(src, dim, query.serverFilters(), "L", 100, T0, T1)));
        }
        for (boolean withRaw : new boolean[]{false, true}) {
            List<List<Map<String, Object>>> expected = pages(c -> sql.events(src, query, c, PAGE + 1, find, List.of(), withRaw));
            assertThat(pages(c -> sql.events(src, query, c, PAGE + 1, find, List.of(), withRaw, read)))
                    .as("events pages, raw %s", withRaw).isEqualTo(expected);
        }
    }

    @Test
    void theFixtureExercisesBothArms_soParityIsNotVacuous() throws Exception {
        mixedFixture();
        ResolvedSource both = ResolvedSource.ofTopics(List.of("feed", "aux"), Map.of());
        // a read that names the lie-carrying members' rows compatible shows the lies: S0's row goes to arm I
        IndexRead lying = new IndexRead(List.of(S0), ALL_MEMBERS, List.of(), false, false);

        assertThat(run(sql.values(both, STATUS, List.of(), null, 100, T0, T1, lying))).extracting(v -> v.get("v")).contains("LIE0");
        // and the faithful read never does
        assertThat(run(sql.values(both, STATUS, List.of(), null, 100, T0, T1, FULL))).extracting(v -> v.get("v"))
                .noneMatch(v -> String.valueOf(v).startsWith("LIE"));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"json:$.status", "json:$.sportId", "header:__TypeId__"})
    void consistentMetadata_givesTheSameDensityValuesAndEvents(String dim) throws Exception {
        mixedFixture();
        StreamDimension d = StreamDimension.lane(dim, "lanesBy");
        String firstValue = dim.equals("json:$.sportId") ? "10" : dim.equals("json:$.status") ? "LIVE" : "Order";
        StreamQuery query = q(dim, "only:" + dim + ":" + firstValue);
        StreamQuery hide = q(dim, "hide:" + dim + ":" + firstValue);

        assertThat(run(sql.density(feed, query, 60, T0, T1, READ))).isEqualTo(run(sql.density(feed, query, 60, T0, T1)));
        assertThat(run(sql.density(feed, hide, 60, T0, T1, READ))).isEqualTo(run(sql.density(feed, hide, 60, T0, T1)));
        assertThat(run(sql.values(feed, d, List.of(), null, 10, T0, T1, READ)))
                .isEqualTo(run(sql.values(feed, d, List.of(), null, 10, T0, T1)));
        StreamFind find = StreamFind.parse("json:$.status:LIVE");
        assertThat(run(sql.events(feed, query, null, 10, find, List.of(), false, READ)))
                .isEqualTo(run(sql.events(feed, query, null, 10, find, List.of(), false)));
    }

    // ------------------------------------------------------------------ text of the arms

    @Test
    void onlyFilters_arePushedIntoArmI() {
        SqlQuery q = sql.density(feed, q("json:$.status", "only:json:$.status:LIVE", "only:json:$.status:OPEN"), 60, T0, T1, READ);

        assertThat(q.sql()).contains(" AND CAST(metadata.fields.\"status\" AS VARCHAR) IN (CAST(? AS VARCHAR), CAST(? AS VARCHAR))")
                .contains("UNION ALL").contains(" AND (g.ix_stamp NOT IN (CAST(? AS VARCHAR)) OR g.ix_stamp IS NULL)");
        assertThat(q.params()).contains(S1, "LIVE", "OPEN");
    }

    static Stream<Arguments> typedLong() {
        return Stream.of(
                Arguments.of(new String[]{"10"}, " AND (TRY_CAST(metadata.fields.\"sportId\" AS BIGINT) = CAST(? AS BIGINT))", List.of(10L)),
                Arguments.of(new String[]{"10", "-3", "0"}, " AND (TRY_CAST(metadata.fields.\"sportId\" AS BIGINT) = CAST(? AS BIGINT)"
                        + " OR TRY_CAST(metadata.fields.\"sportId\" AS BIGINT) = CAST(? AS BIGINT)"
                        + " OR TRY_CAST(metadata.fields.\"sportId\" AS BIGINT) = CAST(? AS BIGINT))", List.of(10L, -3L, 0L)),
                // non-canonical text never equals a BIGINT's text: left out of the typed test
                Arguments.of(new String[]{"010", "20", "+5", "-0", "1e1"}, " AND (TRY_CAST(metadata.fields.\"sportId\" AS BIGINT) = CAST(? AS BIGINT))",
                        List.of(20L)),
                Arguments.of(new String[]{"x", "05", "99999999999999999999"}, null, List.of()));
    }

    @ParameterizedTest
    @MethodSource("typedLong")
    void aLongMembersOnlyFilter_addsOneTypedEqualityPerCanonicalValue_andAnswersAlike(String[] values, String typed,
                                                                                     List<Long> typedParams) throws Exception {
        String[] filters = java.util.Arrays.stream(values).map(v -> "only:json:$.sportId:" + v).toArray(String[]::new);
        StreamQuery query = q("json:$.status", filters);
        SqlQuery withTyped = sql.density(feed, query, 60, T0, T1, TYPED);

        assertThat(withTyped.sql()).contains(" AND CAST(metadata.fields.\"sportId\" AS VARCHAR) IN (");
        if (typed == null) {
            assertThat(withTyped.sql()).doesNotContain("AS BIGINT) = CAST(? AS BIGINT)");
        } else {
            assertThat(withTyped.sql()).contains(typed);
            assertThat(withTyped.params()).containsSubsequence(typedParams.toArray());
        }
        assertThat(sql.density(feed, query, 60, T0, T1, FULL).sql()).as("untyped reads add nothing")
                .doesNotContain("AS BIGINT) = CAST(? AS BIGINT)");
        mixedFixture();
        assertThat(run(withTyped)).isEqualTo(run(sql.density(feed, query, 60, T0, T1)));
        assertThat(run(sql.values(feed, STATUS, query.serverFilters(), null, 50, T0, T1, TYPED)))
                .isEqualTo(run(sql.values(feed, STATUS, query.serverFilters(), null, 50, T0, T1)));
    }

    @Test
    void longMembersMustBeMembers() {
        assertThatThrownBy(() -> new IndexRead(List.of(S1), Map.of(), List.of(), false, false,
                java.util.Set.of(IndexRead.fieldMember("sportId")))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void onlyFiltersWithNone_andHideFilters_areNotPushedDown() {
        SqlQuery q = sql.density(feed, q("json:$.status", "only:json:$.status:LIVE", "only:json:$.status:(none)",
                "hide:header:__TypeId__:Order"), 60, T0, T1, READ);

        assertThat(q.sql()).doesNotContain("CAST(metadata.fields.\"status\" AS VARCHAR) IN (")
                .doesNotContain("CAST(metadata.fields.\"typeId\" AS VARCHAR) IN (");
    }

    @Test
    void everyRequestValueIsBound_andMembersComeFromTheIndexRead() {
        String evil = "x') OR 1=1 --";
        StreamQuery query = q("json:$.status", "header:__TypeId__",
                new String[]{"only:json:$.status:" + evil, "only:key:" + evil, "hide:header:__TypeId__:" + evil},
                new String[]{"json:$.status:" + evil});
        IndexRead read = new IndexRead(List.of("'; DROP TABLE x; --"), ALL_MEMBERS, List.of(), false, false);

        List<SqlQuery> statements = List.of(sql.density(feed, query, 60, T0, T1, read),
                sql.events(feed, query, null, 10, StreamFind.parse("json:$.status:" + evil), List.of(), true, read),
                sql.values(feed, TYPE, query.serverFilters(), evil, 10, T0, T1, read));

        for (SqlQuery s : statements) {
            assertThat(s.sql()).doesNotContain(evil).doesNotContain("DROP");
            assertThat(s.params()).contains(evil, "'; DROP TABLE x; --");
        }
    }

    static Stream<String> invalidMembers() {
        return Stream.of("metadata.fields.status", "metadata.fields.\"a\" OR 1=1", "metadata.fields.\"Status\"",
                "metadata.fields.\"a\"\"b\"", "metadata.entities.order", "metadata.fields.\"a" + "b".repeat(63) + "\"");
    }

    @ParameterizedTest
    @MethodSource("invalidMembers")
    void membersMustBeValidatedFieldMemberPaths(String member) {
        assertThatThrownBy(() -> new IndexRead(List.of(S1), Map.of(STATUS, member), List.of(), false, false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Status", "1a", "a b", "a\"", "a.b", ""})
    void fieldMemberRejectsInvalidNames(String name) {
        assertThatThrownBy(() -> IndexRead.fieldMember(name)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fieldAndEntityMembersAreQuotedChainedPaths() {
        assertThat(IndexRead.fieldMember("sportId")).isEqualTo("metadata.fields.\"sportId\"");
        assertThat(IndexRead.entityMember("fixture")).isEqualTo("metadata.entities.fixture");
        assertThatThrownBy(() -> IndexRead.entityMember("Bad-Type")).isInstanceOf(IllegalArgumentException.class);
        assertThat(IndexRead.NONE.active()).isFalse();
        assertThat(READ.active()).isTrue();
    }

    // ------------------------------------------------------------------ pushdown on a real DuckLake table

    @Test
    void armIsOnlyPredicate_reachesTheDuckLakeScan(@TempDir Path dir) throws Exception {
        try (Connection lake = DuckDBTestSupport.newDuckLakeConnection(dir); Statement st = lake.createStatement()) {
            com.joxette.replay.HeadersHelper.registerMacros(lake);
            st.execute("CREATE TABLE lake.main.general_feed (recorded_at TIMESTAMPTZ NOT NULL, kafka_offset BIGINT NOT NULL,"
                    + " kafka_partition INTEGER NOT NULL, kafka_timestamp TIMESTAMPTZ NOT NULL, kafka_key BLOB, kafka_value BLOB,"
                    + " metadata VARIANT, ix_stamp VARCHAR, headers STRUCT(key VARCHAR, value VARCHAR)[], message_type VARCHAR)");
            st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
            st.execute("INSERT INTO lake.main.general_feed SELECT TIMESTAMPTZ '2026-12-07 10:00:01+00', i, 0,"
                    + " TIMESTAMPTZ '2026-12-07 10:00:01+00', encode('k'), encode('{\"status\":\"LIVE\"}'),"
                    + " from_json('{\"fields\":{\"status\":\"LIVE\"},\"stamp\":\"" + S1 + "\"}', '" + SCHEMA + "')::VARIANT, '" + S1
                    + "', [], NULL"
                    + " FROM range(10) t(i)");
            // rows written before the index (no metadata, no ix_stamp): arm F's
            st.execute("INSERT INTO lake.main.general_feed SELECT TIMESTAMPTZ '2026-12-07 10:00:02+00', i, 0,"
                    + " TIMESTAMPTZ '2026-12-07 10:00:02+00', encode('k'), encode('{\"status\":\"LIVE\"}'), NULL, NULL, [], NULL"
                    + " FROM range(10, 20) t(i)");
            SqlQuery q = sql.density(feed, q("json:$.status", "only:json:$.status:LIVE"), 60, T0, T1, READ);
            StringBuilder plan = new StringBuilder();
            try (PreparedStatement ps = lake.prepareStatement("EXPLAIN (FORMAT JSON) " + q.sql())) {
                q.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) plan.append(rs.getString(2)).append('\n');
                }
            }
            List<String> scans = new ArrayList<>();
            collectScans(JsonMapper.builder().build().readTree(plan.toString()), scans);

            // arm I: the stamp test and the pushed-down only filter sit in the scan, which reads the shredded member
            assertThat(scans).anySatisfy(scan -> assertThat(scan)
                    .contains("(ix_stamp = '" + S1 + "')")
                    .contains("CAST(variant_extract(variant_extract(metadata, 'fields'), 'status') AS VARCHAR) IN ('LIVE')")
                    .contains("metadata.fields.status")
                    .doesNotContain("kafka_value"));
            // arm F: every other row, decoded
            assertThat(scans).anySatisfy(scan -> assertThat(scan)
                    .contains("((NOT (ix_stamp IN ('" + S1 + "'))) OR (ix_stamp IS NULL))").contains("json_extract_string"));
        }
    }

    /** The {@code extra_info} of every DUCKLAKE_SCAN node of an {@code EXPLAIN (FORMAT JSON)} plan, as text. */
    private static void collectScans(JsonNode node, List<String> out) {
        if (node.isArray()) {
            for (JsonNode child : node) collectScans(child, out);
            return;
        }
        if ("DUCKLAKE_SCAN".equals(node.path("name").asString())) out.add(node.path("extra_info").toString());
        for (JsonNode child : node.path("children")) collectScans(child, out);
    }
}
