package com.joxette.timeline;

import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class StreamSqlTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-06T11:00:00Z");

    Connection conn;
    final StreamSql sql = new StreamSql();

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "orders.events");
        DuckDBTestSupport.createGeneralCassetteTable(conn, "payments.events");
        DuckDBTestSupport.createEntityTable(conn, "order");
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    /** One general row; {@code secondsAfterT0} places it, value is JSON text or raw bytes. */
    void general(String topic, int partition, long offset, int secondsAfterT0, String key, String json,
                 String messageType, String headerKey, String headerValue) throws SQLException {
        general(topic, partition, offset, secondsAfterT0, 5, key, json, messageType, headerKey, headerValue);
    }

    /** {@link #general} recorded {@code recordedAfterMs} after its Kafka timestamp (copies of one message differ there). */
    void general(String topic, int partition, long offset, int secondsAfterT0, long recordedAfterMs, String key, String json,
                 String messageType, String headerKey, String headerValue) throws SQLException {
        String table = "lake.main.general_" + com.joxette.db.SchemaManager.normalize(topic);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, ?, ?, ?, ?, ?, NULL, CASE WHEN ? IS NULL THEN [] ELSE [{'key': ?, 'value': ?}] END, ?)")) {
            Instant ts = T0.plusSeconds(secondsAfterT0);
            ps.setTimestamp(1, Timestamp.from(ts.plusMillis(recordedAfterMs)));
            ps.setLong(2, offset);
            ps.setInt(3, partition);
            ps.setTimestamp(4, Timestamp.from(ts));
            ps.setBytes(5, key == null ? null : key.getBytes(StandardCharsets.UTF_8));
            ps.setBytes(6, json == null ? null : json.getBytes(StandardCharsets.UTF_8));
            ps.setString(7, headerKey);
            ps.setString(8, headerKey);
            ps.setString(9, headerValue);
            ps.setString(10, messageType);
            ps.executeUpdate();
        }
    }

    void entity(String id, String topic, int partition, long offset, int secondsAfterT0, String messageType) throws SQLException {
        DuckDBTestSupport.insertEntityRow(conn, "order", id, com.joxette.replay.MessageRouter.computeBucket("order", id, 256),
                messageType, topic, partition, offset, T0.plusSeconds(secondsAfterT0), T0.plusSeconds(secondsAfterT0),
                "k-" + id, ("{\"order_id\":\"" + id + "\"}").getBytes(StandardCharsets.UTF_8));
    }

    List<Map<String, Object>> run(SqlQuery q) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    for (int i = 1; i <= n; i++) row.put(rs.getMetaData().getColumnLabel(i), rs.getObject(i));
                    rows.add(row);
                }
            }
        }
        return rows;
    }

    static StreamQuery query(String topics, String lanesBy, String colourBy, String[] filters, String[] pinned) {
        return StreamQuery.of(topics, null, null, lanesBy, colourBy, filters, pinned, T0, T1);
    }

    static ResolvedSource both() {
        return ResolvedSource.ofTopics(List.of("orders.events", "payments.events"), Map.of());
    }

    @Test
    void densityCountsPerLaneColourAndEpochAlignedBucket() throws Exception {
        general("orders.events", 0, 1, 5, "k1", "{\"s\":\"A\"}", "OrderCreated", null, null);
        general("orders.events", 1, 2, 30, "k2", "{\"s\":\"A\"}", "OrderCreated", null, null);
        general("orders.events", 1, 3, 70, "k3", "{\"s\":\"B\"}", "OrderPaid", null, null);
        general("payments.events", 0, 1, 10, "k1", "{\"s\":\"A\"}", null, null, null);

        var rows = run(sql.density(both(), query("orders.events,payments.events", "topic", "partition", null, null), 60, T0, T1));

        long minute0 = T0.toEpochMilli(), minute1 = T0.plusSeconds(60).toEpochMilli();
        assertThat(rows).extracting(r -> r.get("lane") + "|" + r.get("colour") + "|" + r.get("t") + "|" + r.get("n"))
                .containsExactlyInAnyOrder(
                        "orders.events|0|" + minute0 + "|1",
                        "orders.events|1|" + minute0 + "|1",
                        "orders.events|1|" + minute1 + "|1",
                        "payments.events|0|" + minute0 + "|1");
        assertThat(rows).allSatisfy(r -> assertThat(((Number) r.get("other_values")).longValue()).isZero());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic             | orders.events,payments.events",
            "partition         | 0,1",
            "messageType       | (none),OrderCreated",
            "header:__TypeId__ | (none),com.x.Order",
            "json:$.s          | A,B",
            "json:$.n.v[1]     | (none),2",
    })
    void everyLaneDimension(String lanesBy, String expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\",\"n\":{\"v\":[1,2]}}", "OrderCreated", "__TypeId__", "com.x.Order");
        general("payments.events", 1, 1, 2, "k2", "{\"s\":\"B\"}", null, null, null);
        general("payments.events", 1, 2, 3, "k3", "not json at all", null, null, null);

        var rows = run(sql.density(both(), query("orders.events,payments.events", lanesBy, null, null, null), 3600, T0, T1));

        List<String> lanes = rows.stream().map(r -> (String) r.get("lane")).distinct().sorted().toList();
        List<String> want = new ArrayList<>(List.of(expected.split(",")));
        if (lanesBy.equals("json:$.s")) want.add("(none)");   // the non-JSON row
        assertThat(lanes).containsExactlyInAnyOrderElementsOf(want);
    }

    @Test
    void foldsEverythingAfterTheTop50IntoOtherAndAlwaysKeepsPinnedLanes() throws Exception {
        long offset = 0;
        for (int type = 0; type < 60; type++) {
            for (int copy = 0; copy <= 60 - type; copy++) {   // type 0 is the busiest, type 59 the quietest
                general("orders.events", 0, offset++, (int) (offset % 3000), null, "{}", "t" + type, null, null);
            }
        }
        var rows = run(sql.density(both(), query("orders.events,payments.events", "messageType", null, null, new String[]{"t59"}), 3600, T0, T1));

        List<String> kept = rows.stream().map(r -> (String) r.get("lane")).filter(java.util.Objects::nonNull).distinct().toList();
        assertThat(kept).hasSize(50).contains("t59", "t0").doesNotContain("t49");
        assertThat(rows).allSatisfy(r -> assertThat(((Number) r.get("other_values")).longValue()).isEqualTo(10));
        long folded = rows.stream().filter(r -> r.get("lane") == null).mapToLong(r -> ((Number) r.get("n")).longValue()).sum();
        long expectedFolded = 0;
        for (int type = 49; type <= 58; type++) expectedFolded += 61 - type;
        assertThat(folded).isEqualTo(expectedFolded);
    }

    /** 60 message types on orders.events: t0 is the busiest (61 events), t59 the quietest (2). */
    void sixtyLaneValues() throws SQLException {
        long offset = 0;
        for (int type = 0; type < 60; type++) {
            for (int copy = 0; copy <= 60 - type; copy++) {
                general("orders.events", 0, offset++, (int) (offset % 3000), null, "{}", "t" + type, null, null);
            }
        }
    }

    List<String> lanes(String[] pinned, String[] keep) throws SQLException {
        StreamQuery q = StreamQuery.of("orders.events,payments.events", null, null, "messageType", null, null, pinned, keep, null, T0, T1);
        var rows = run(sql.density(both(), q, 3600, T0, T1));
        return rows.stream().map(r -> (String) r.get("lane")).filter(java.util.Objects::nonNull).distinct().toList();
    }

    @Test
    void keptLanesWinOverBusierOnes() throws Exception {
        sixtyLaneValues();
        assertThat(lanes(null, new String[]{"t54"})).hasSize(50).contains("t54", "t0", "t48").doesNotContain("t49");
    }

    @Test
    void keptLaneWithoutEventsTakesNoSlot() throws Exception {
        sixtyLaneValues();
        assertThat(lanes(null, new String[]{"ghost", "t54"})).hasSize(50).contains("t54", "t48").doesNotContain("ghost", "t49");
    }

    @Test
    void pinnedStillTakeSlotsWithKeep() throws Exception {
        sixtyLaneValues();
        assertThat(lanes(new String[]{"t59", "ghost"}, new String[]{"t54", "t59"}))
                .hasSize(49).contains("t59", "t54", "t0", "t46").doesNotContain("t47", "ghost");
    }

    @Test
    void withoutKeepTheStatementIsTodays() {
        StreamQuery plain = query("orders.events,payments.events", "messageType", null, null, new String[]{"t1"});
        StreamQuery empty = StreamQuery.of("orders.events,payments.events", null, null, "messageType", null, null,
                new String[]{"t1"}, new String[0], null, T0, T1);
        SqlQuery a = sql.density(both(), plain, 3600, T0, T1), b = sql.density(both(), empty, 3600, T0, T1);
        assertThat(b.sql()).isEqualTo(a.sql()).doesNotContain("is_kept");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "hide:messageType:OrderCreated    | 2",
            "hide:partition:1                 | 2",
            "hide:key:k1                      | 2",
            "hide:topic:payments.events       | 2",
            "hide:header:__TypeId__:com.x.Ord | 2",
            "hide:json:$.s:A                  | 1",
            "dim:messageType:OrderCreated     | 3",
            "hide:messageType:x' OR '1'='1    | 3",
            "hide:messageType:(none)          | 1",
            "hide:header:__TypeId__:(none)    | 1",
    })
    void appliesHideFiltersAndBindsTheirValues(String filter, long expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\"}", "OrderCreated", "__TypeId__", "com.x.Ord");
        general("orders.events", 1, 2, 2, "k2", "{\"s\":\"A\"}", null, null, null);
        general("payments.events", 0, 1, 3, "k3", "{\"s\":\"B\"}", null, null, null);

        var rows = run(sql.density(both(), query("orders.events,payments.events", "topic", null, new String[]{filter}, null), 3600, T0, T1));

        assertThat(rows.stream().mapToLong(r -> ((Number) r.get("n")).longValue()).sum()).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "only:messageType:OrderCreated                                         | 1",
            "only:partition:1                                                      | 1",
            "only:key:k1                                                           | 1",
            "only:topic:payments.events                                            | 1",
            "only:header:__TypeId__:com.x.Ord                                      | 1",
            "only:json:$.s:A                                                       | 2",
            "only:messageType:(none)                                               | 2",
            "only:header:__TypeId__:(none)                                         | 2",
            "only:json:$.missing:(none)                                            | 3",
            "only:messageType:x' OR '1'='1                                         | 0",
            "only:partition:0;only:partition:1                                     | 3",
            "only:topic:orders.events;only:partition:0                             | 1",
            "only:topic:orders.events;only:topic:payments.events;only:partition:0  | 2",
            "only:topic:orders.events;hide:partition:1                             | 1",
            "only:messageType:(none);hide:topic:payments.events                    | 1",
            "dim:messageType:OrderCreated                                          | 3",
    })
    void appliesOnlyFiltersOrWithinAKeyAndAcrossKeysUnderHide(String filters, long expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\"}", "OrderCreated", "__TypeId__", "com.x.Ord");
        general("orders.events", 1, 2, 2, "k2", "{\"s\":\"A\"}", null, null, null);
        general("payments.events", 0, 1, 3, "k3", "{\"s\":\"B\"}", null, null, null);
        StreamQuery q = query("orders.events,payments.events", "topic", null, filters.split(";"), null);

        long density = run(sql.density(both(), q, 3600, T0, T1)).stream().mapToLong(r -> ((Number) r.get("n")).longValue()).sum();
        long events = run(sql.events(both(), q, null, 100, null, List.of())).size();
        long values = run(sql.values(both(), StreamDimension.TOPIC, q.serverFilters(), null, 50, T0, T1)).stream()
                .mapToLong(r -> ((Number) r.get("n")).longValue()).sum();
        assertThat(List.of(density, events, values)).containsOnly(expected);
    }

    @Test
    void entityOnlyFiltersAreOrEdExistsSubqueriesPrunedByBucketAndBoundedByTheWindow() {
        StreamQuery q = query("orders.events", "topic", null, new String[]{"only:entity:order:o-1", "only:entity:order:o-2"}, null);
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of()).withFilterBuckets(Map.of("order", 256));
        SqlQuery s = sql.density(src, q, 60, T0, T1);
        assertThat(s.sql()).contains(" AND (EXISTS (SELECT 1 FROM lake.main.entity_order x WHERE x.bucket = CAST(? AS INTEGER)"
                + " AND x.entity_id = CAST(? AS VARCHAR) AND x.topic = src.topic AND x.kafka_partition = src.kafka_partition"
                + " AND x.kafka_offset = src.kafka_offset AND x.kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))"
                + " AND x.kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))) OR EXISTS (SELECT 1 FROM lake.main.entity_order x");
        assertThat(s.params()).contains("o-1", "o-2",
                MessageRouter.computeBucket("order", "o-1", 256), MessageRouter.computeBucket("order", "o-2", 256));
    }

    @Test
    void eventsArePagedInTimeOrderWithoutDuplicates() throws Exception {
        general("orders.events", 0, 1, 10, "k1", "{\"s\":\"A\"}", null, null, null);
        general("orders.events", 0, 1, 10, "k1", "{\"s\":\"A\"}", null, null, null);   // at-least-once duplicate
        general("payments.events", 0, 7, 10, "k2", "{\"s\":\"B\"}", null, null, null);   // same instant, other topic
        general("orders.events", 1, 2, 20, "k3", "x".repeat(400), null, null, null);
        StreamQuery q = query("orders.events,payments.events", "topic", "partition", null, null);

        var first = run(sql.events(both(), q, null, 2, null, List.of()));
        assertThat(first).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset"))
                .containsExactly("orders.events:1", "payments.events:7");
        var last = first.get(1);
        StreamCursor after = new StreamCursor(((Number) last.get("ts_us")).longValue(), (String) last.get("topic"),
                ((Number) last.get("kafka_partition")).intValue(), ((Number) last.get("kafka_offset")).longValue());

        var second = run(sql.events(both(), q, after, 2, null, List.of()));
        assertThat(second).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset")).containsExactly("orders.events:2");
        assertThat((String) second.get(0).get("preview")).hasSize(256);
        assertThat(second.get(0).get("lane")).isEqualTo("orders.events");
        assertThat(second.get(0).get("colour")).isEqualTo("1");
        assertThat(second.get(0).get("key_text")).isEqualTo("k3");
    }

    /** The dedup window and the page's ORDER BY ... LIMIT run on key columns; the page's rows are fetched afterwards. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void eventsDedupOnlyTheKeyColumns_thenFetchThePageRows(boolean withRaw) {
        StreamQuery q = StreamQuery.of("orders.events,payments.events", null, null, "json:$.s", "header:region",
                new String[]{"only:json:$.s:A"}, null, new String[]{"json:$.s:A"}, T0, T1);
        String text = sql.events(both(), q, new StreamCursor(StreamSql.micros(T0), "orders.events", 0, 1L), 10,
                StreamFind.parse("text:needle"), List.of(), withRaw).sql();

        assertThat(text).contains("WITH src AS NOT MATERIALIZED (");
        String keyed = text.substring(text.indexOf("), keyed AS ("), text.indexOf("), pg AS ("));
        assertThat(keyed).startsWith("), keyed AS (SELECT topic, kafka_partition, kafka_offset, entity_id, kafka_timestamp,"
                        + " recorded_at FROM src WHERE")
                .contains("QUALIFY row_number() OVER (PARTITION BY topic, kafka_partition, kafka_offset, entity_id"
                        + " ORDER BY recorded_at DESC) = 1")
                .doesNotContain(" AS lane").doesNotContain("headers_get").doesNotContain("preview");
        String page = text.substring(text.indexOf("), pg AS ("), text.indexOf(") SELECT ", text.indexOf("), pg AS (")));
        assertThat(page).contains("FROM keyed WHERE (epoch_us(kafka_timestamp), topic, kafka_partition, kafka_offset) > (")
                .contains("ORDER BY kafka_timestamp, topic, kafka_partition, kafka_offset LIMIT")
                .doesNotContain("kafka_value").doesNotContain("headers");
        assertThat(text).contains("FROM pg JOIN src ON src.topic = pg_topic AND src.kafka_partition = pg_partition"
                + " AND src.kafka_offset = pg_offset AND src.kafka_timestamp = pg_ts AND src.recorded_at = pg_ra"
                + " AND src.entity_id IS NOT DISTINCT FROM pg_entity_id");
    }

    /** Copies of one message recorded at different times: the newest copy's own columns, once, in place. */
    @Test
    void eventsKeepTheNewestCopyOfAMessage_withItsOwnColumns() throws Exception {
        general("orders.events", 0, 1, 10, 5, "k-old", "{\"s\":\"old\"}", "Old", "region", "eu");
        general("orders.events", 0, 1, 10, 900, "k-new", "{\"s\":\"new\"}", "New", "region", "us");
        general("orders.events", 0, 1, 10, 400, "k-mid", "{\"s\":\"mid\"}", "Mid", "region", "ap");
        general("payments.events", 0, 1, 10, 5, "k-pay", "{\"s\":\"pay\"}", null, null, null);   // same key, other topic
        general("orders.events", 0, 2, 11, 5, "k2", "{\"s\":\"x\"}", null, null, null);
        general("orders.events", 0, 2, 11, 5, "k2", "{\"s\":\"x\"}", null, null, null);        // an exact twin
        StreamQuery q = query("orders.events,payments.events", "json:$.s", "header:region", null, null);

        var rows = run(sql.events(both(), q, null, 10, null, List.of(), true));

        assertThat(rows).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset") + " " + r.get("key_text") + " "
                        + r.get("message_type") + " " + r.get("lane") + " " + r.get("colour") + " " + r.get("preview") + " "
                        + (((Number) r.get("ra_us")).longValue() - ((Number) r.get("ts_us")).longValue()) / 1000)
                .containsExactly(
                        "orders.events:1 k-new New new us {\"s\":\"new\"} 900",
                        "payments.events:1 k-pay null pay (none) {\"s\":\"pay\"} 5",
                        "orders.events:2 k2 null x (none) {\"s\":\"x\"} 5");
        assertThat(rows.getFirst().get("headers")).asString().contains("us").doesNotContain("eu");
    }

    @Test
    void readsTheEntityTableFilteredByIdAndBucket() throws Exception {
        entity("o-1", "orders.events", 0, 1, 1, "OrderCreated");
        entity("o-1", "payments.events", 0, 9, 2, "PaymentTaken");
        entity("o-2", "orders.events", 0, 2, 3, "OrderCreated");
        ResolvedSource src = ResolvedSource.ofEntity("order", "o-1", 256, List.of("orders.events", "payments.events"), Map.of());
        StreamQuery q = StreamQuery.of(null, "order:o-1", null, null, "messageType", null, null, T0, T1);

        var events = run(sql.events(src, q, null, 10, null, List.of()));

        assertThat(events).extracting(r -> r.get("lane") + "|" + r.get("colour") + "|" + r.get("entity_id"))
                .containsExactly("orders.events|OrderCreated|o-1", "payments.events|PaymentTaken|o-1");
        var density = run(sql.density(src, q, 3600, T0, T1));
        assertThat(density).hasSize(2);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "key:k2               | orders.events:2",
            "text:needle          | orders.events:2",
            "json:$.s:B           | payments.events:5",
            "entity:o-9           | payments.events:5",
    })
    void findsByKeyTextJsonAndEntity(String find, String expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\"}", null, null, null);
        general("orders.events", 0, 2, 2, "k2", "{\"s\":\"A\",\"t\":\"a needle here\"}", null, null, null);
        general("payments.events", 0, 5, 3, "k3", "{\"s\":\"B\"}", null, null, null);
        entity("o-9", "payments.events", 0, 5, 3, "PaymentTaken");

        var rows = run(sql.events(both(), query("orders.events,payments.events", "topic", null, null, null),
                null, 50, StreamFind.parse(find), List.of(new StreamSql.EntityTypeBuckets("order", 256))));

        assertThat(rows).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset")).containsExactly(expected);
    }

    @Test
    void configQueriesReadThePlainTables() throws Exception {
        try (var st = conn.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.events', 'both', false), ('audit', 'general', true)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 64)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.events')");
        }
        assertThat(run(sql.topicConfigs(List.of("orders.events", "audit", "missing"))))
                .extracting(r -> r.get("topic") + "|" + r.get("mode") + "|" + r.get("paused"))
                .containsExactlyInAnyOrder("orders.events|both|false", "audit|general|true");
        assertThat(run(sql.entityTypeBuckets("order"))).extracting(r -> r.get("bucket_count")).containsExactly(64);
        assertThat(run(sql.entitySourceTopics("order"))).extracting(r -> r.get("topic")).containsExactly("orders.events");
        assertThat(run(sql.entityTypesForTopics(List.of("orders.events")))).extracting(r -> r.get("entity_type")).containsExactly("order");
        assertThat(run(sql.probe())).hasSize(1);
    }

    @Test
    void cursorInsideASameTimestampTieAcrossTopicsNeitherSkipsNorRepeats() throws Exception {
        general("orders.events", 0, 1, 10, "k1", "{}", null, null, null);
        general("orders.events", 0, 1, 10, "k1", "{}", null, null, null);   // duplicate
        general("payments.events", 0, 7, 10, "k2", "{}", null, null, null);
        general("orders.events", 0, 2, 5, "k0", "{}", null, null, null);    // before the cursor instant
        StreamQuery q = query("orders.events,payments.events", "topic", null, null, null);
        StreamCursor after = new StreamCursor(T0.plusSeconds(10).toEpochMilli() * 1000, "orders.events", 0, 1);

        var page = run(sql.events(both(), q, after, 1, null, List.of()));
        assertThat(page).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset")).containsExactly("payments.events:7");
        var rest = run(sql.events(both(), q, new StreamCursor(T0.plusSeconds(10).toEpochMilli() * 1000, "payments.events", 0, 7), 5, null, List.of()));
        assertThat(rest).isEmpty();
    }

    @Test
    void invalidEntityTypesInFindAreDroppedNotBuiltIntoSql() throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{}", null, null, null);
        var bad = List.of(new StreamSql.EntityTypeBuckets("order; DROP TABLE x", 256), new StreamSql.EntityTypeBuckets("Bad-Type", 4));
        SqlQuery q = sql.events(both(), query("orders.events", "topic", null, null, null), null, 10, StreamFind.parse("entity:o-1"), bad);
        assertThat(q.sql()).doesNotContain("DROP").doesNotContain("Bad-Type").contains("FALSE");
        assertThat(run(q)).isEmpty();
    }

    @Test
    void entityFiltersBindTheIdAndPruneByBucket() {
        StreamQuery q = StreamQuery.of("orders.events", null, null, "topic", null, new String[]{"hide:entity:order:x' OR 1=1 --"}, null,
                Instant.parse("2026-12-06T10:00:00Z"), Instant.parse("2026-12-06T11:00:00Z"));
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of()).withFilterBuckets(Map.of("order", 256));
        SqlQuery sql = new StreamSql().density(src, q, 60, q.from(), q.to());
        assertThat(sql.sql()).contains("NOT EXISTS (SELECT 1 FROM lake.main.entity_order x WHERE x.bucket = ")
                .doesNotContain("OR 1=1");
        assertThat(sql.params()).contains("x' OR 1=1 --", MessageRouter.computeBucket("order", "x' OR 1=1 --", 256));
    }

    @Test
    void entityHideSubqueryIsBoundedByTheWindow() {
        StreamQuery q = query("orders.events", "topic", null, new String[]{"hide:entity:order:o-1"}, null);
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of()).withFilterBuckets(Map.of("order", 256));
        String text = sql.density(src, q, 60, T0, T1).sql();
        assertThat(text).contains("x.kafka_offset = src.kafka_offset AND x.kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))"
                + " AND x.kafka_timestamp < make_timestamptz(CAST(? AS BIGINT)))");
    }

    @ParameterizedTest
    @ValueSource(strings = {"hide:entity:order:o-1", "only:entity:order:o-1"})
    void anEntityFilterWithoutItsBucketCountIsAProgrammingError(String filter) {
        StreamQuery q = query("orders.events", "topic", null, new String[]{filter}, null);
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> sql.density(src, q, 60, T0, T1))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void valuesBindThePrefix() {
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of());
        SqlQuery sql = new StreamSql().values(src, StreamDimension.TOPIC, List.of(), "a'b", 50,
                Instant.parse("2026-12-06T10:00:00Z"), Instant.parse("2026-12-06T11:00:00Z"));
        assertThat(sql.sql()).contains("starts_with(v, CAST(? AS VARCHAR))").doesNotContain("a'b");
        assertThat(sql.params()).contains("a'b", 50);
    }

    @Test
    void rangeBindsTheEntityIdAndPrunesByBucket() throws Exception {
        String id = "x' OR 1=1 --";
        ResolvedSource src = ResolvedSource.ofEntity("order", id, 256, List.of("orders.events"), Map.of());
        SqlQuery q = sql.range(src);
        assertThat(q.sql()).contains("bucket = CAST(? AS INTEGER) AND entity_id = CAST(? AS VARCHAR)")
                .contains("min(kafka_timestamp)").contains("max(kafka_timestamp)").doesNotContain("OR 1=1");
        assertThat(q.params()).containsExactly(MessageRouter.computeBucket("order", id, 256), id);
        assertThat(run(q)).singleElement().satisfies(r -> {
            assertThat(r.get("from_us")).isNull();
            assertThat(r.get("to_us")).isNull();
        });
    }

    @Test
    void rangeSpansEveryTopicOfATopicsSourceWithTheTopicNamesBound() throws Exception {
        general("orders.events", 0, 1, 7, "k1", "{}", null, null, null);
        general("payments.events", 0, 5, 99999, "k2", "{}", null, null, null);
        SqlQuery q = sql.range(both());
        assertThat(q.params()).containsExactly("orders.events", "payments.events");
        assertThat(run(q)).singleElement().satisfies(r -> {
            assertThat(r.get("from_us")).isEqualTo(StreamSql.micros(T0.plusSeconds(7)));
            assertThat(r.get("to_us")).isEqualTo(StreamSql.micros(T0.plusSeconds(99999)));
        });
    }

    @Test
    void headerKeysBindTheEscapedSearchAndTheLimitAndSampleLikeFields() throws Exception {
        general("orders.events", 0, 1, 5, "k1", "{}", null, "h", "v");

        SqlQuery search = sql.headerKeys(both(), T0, T1, "x' OR 1=1 --%_\\", 7);
        assertThat(search.sql()).contains("ILIKE '%' || CAST(? AS VARCHAR) || '%' ESCAPE '\\'")
                .doesNotContain("OR 1=1")
                .doesNotContain("kafka_offset LIMIT");           // a search scans every row of the window
        assertThat(search.params()).contains("x' OR 1=1 --\\%\\_\\\\", 7);
        assertThat(run(search)).singleElement().satisfies(r -> {
            assertThat(r.get("header_key")).isNull();           // nothing matches: one row still carries the count
            assertThat(r.get("sampled")).isEqualTo(1L);
        });

        SqlQuery sample = sql.headerKeys(both(), T0, T1, null, 20);
        assertThat(sample.sql()).contains("ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset LIMIT CAST(? AS INTEGER)")
                .doesNotContain("ILIKE");
        assertThat(sample.params()).contains(StreamLimits.HEADER_KEYS_SAMPLE, 20);
        assertThat(run(sample)).singleElement().satisfies(r -> {
            assertThat(r.get("header_key")).isEqualTo("h");
            assertThat(r.get("row_count")).isEqualTo(1L);
            assertThat(r.get("sampled")).isEqualTo(1L);
        });
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "plain  | plain",
            "50%    | 50\\%",
            "a_b    | a\\_b",
    })
    void escapeLikeMakesPercentAndUnderscoreLiteral(String text, String escaped) {
        assertThat(StreamSql.escapeLike(text)).isEqualTo(escaped);
        assertThat(StreamSql.escapeLike("a\\b")).isEqualTo("a\\\\b");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "false | topic,kafka_partition,kafka_offset,ts_us,ra_us,key_text,message_type,lane,colour,entity_id,preview,dimmed",
            "true  | topic,kafka_partition,kafka_offset,ts_us,ra_us,key_text,message_type,lane,colour,entity_id,preview,kafka_value,headers,dimmed",
    })
    void dimChipsAddOnlyTheDimmedColumnToAnEventsRow(boolean withRaw, String columns) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\"}", "OrderCreated", "region", "eu");
        StreamQuery q = StreamQuery.of("orders.events", null, null, "topic", null, null, null,
                new String[]{"json:$.s:B", "header:region:eu"}, T0, T1);
        List<Map<String, Object>> rows = run(sql.events(both(), q, null, 10, null, List.of(), withRaw));
        assertThat(rows).singleElement().satisfies(r -> {
            assertThat(String.join(",", r.keySet())).isEqualTo(columns);
            assertThat(r.get("dimmed")).isEqualTo(true);
        });
    }
}
