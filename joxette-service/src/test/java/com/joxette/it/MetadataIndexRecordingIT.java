package com.joxette.it;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Spec 13 end-to-end: two matchers per type (ids in different fields), indexed fields, one conflicting message,
 * a message no matcher matches, all five field types and a non-faithful value, before and after a flush to Parquet.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class MetadataIndexRecordingIT {

    static final String TOPIC = "mi-poly";

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.index.enabled", () -> "true");
    }

    @LocalServerPort int port;
    @Autowired Connection duckDB;
    @Autowired MeterRegistry meters;

    private final RestClient rest = RestClient.create();

    private static final String[] VALUES = {
            "{\"fixtureId\":\"f1\",\"status\":\"LIVE\",\"sportId\":10,\"price\":1.5,\"inPlay\":true,\"kickoff\":\"2026-01-02T03:04:05Z\"}",
            "{\"fixture\":{\"id\":\"f2\"},\"status\":\"OPEN\",\"sportId\":11,\"price\":2.25,\"inPlay\":false,\"kickoff\":\"2026-01-02T03:04:06Z\"}",
            // f3 also matches the second matcher (a conflict, the first wins); "sportId" as text is coerced, so skipped
            "{\"fixtureId\":\"f3\",\"fixture\":{\"id\":\"f4\"},\"status\":\"VOID\",\"sportId\":\"12\",\"price\":3.0,\"inPlay\":true,\"kickoff\":\"2026-01-02T03:04:07Z\"}",
            "{\"other\":1,\"status\":\"X\"}"};

    private static final List<String> FIELDS = List.of("status", "sportId", "price", "inPlay", "kickoff");

    @Test
    void recordsIdsFromEitherMatcher_indexesFields_andCountsTheConflict() throws Exception {
        ListAppender<ILoggingEvent> conflictLog = new ListAppender<>();
        conflictLog.start();
        ch.qos.logback.classic.Logger conflictLogger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("com.joxette.index.ConflictReporter");
        conflictLogger.addAppender(conflictLog);
        try {
            run(conflictLog);
        } finally {
            conflictLogger.detachAppender(conflictLog);
        }
    }

    private void run(ListAppender<ILoggingEvent> conflictLog) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }

        // Config first, messages last: every message is routed with the final config.
        rest.post().uri(url("/entities")).body(Map.of("type", "mi_fixture", "buckets", 16)).retrieve().toBodilessEntity();
        Map<String, Object> source = new HashMap<>();
        source.put("topic", TOPIC);
        source.put("mode", "both");
        source.put("matchers", List.of(Map.of("idSource", "value", "idExpression", "$.fixtureId"),
                                       Map.of("idSource", "value", "idExpression", "$.fixture.id")));
        rest.post().uri(url("/entities/mi_fixture/sources")).body(source).retrieve().toBodilessEntity();
        rest.post().uri(url("/topics")).body(Map.of("topic", TOPIC, "mode", "both", "startFrom", "earliest"))
                .retrieve().toBodilessEntity();
        rest.put().uri(url("/topics/" + TOPIC + "/index/fields"))
                .body(List.of(
                        Map.of("name", "status", "source", "value", "expression", "$.status", "type", "string"),
                        Map.of("name", "sportId", "source", "value", "expression", "$.sportId", "type", "long"),
                        Map.of("name", "price", "source", "value", "expression", "$.price", "type", "double"),
                        Map.of("name", "inPlay", "source", "value", "expression", "$.inPlay", "type", "boolean"),
                        Map.of("name", "kickoff", "source", "value", "expression", "$.kickoff", "type", "timestamp")))
                .retrieve().toBodilessEntity();
        // the source mapping reaches the router through an async config event: wait until the plan shows it
        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(100)).untilAsserted(() ->
                assertThat(rest.get().uri(url("/topics/" + TOPIC + "/index")).retrieve().body(String.class))
                        .contains("\"type\":\"mi_fixture\"").contains("\"name\":\"kickoff\""));

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
            for (String v : VALUES) {
                producer.send(new ProducerRecord<>(TOPIC, "k", v.getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS);
            }
        }

        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            assertThat(scalar("SELECT count(*) FROM lake.main.general_mi_poly WHERE metadata IS NOT NULL")).isEqualTo(4L);
            assertThat(scalar("SELECT count(*) FROM lake.main.entity_mi_fixture")).isEqualTo(3L);
        });
        // rows are counted after the write completes
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(rows("indexed")).isEqualTo(5.0);
            assertThat(rows("partial")).isEqualTo(2.0);
        });

        List<Long> matcherIds = new ArrayList<>();   // in ordinal order: [$.fixtureId, $.fixture.id]
        for (List<Object> r : query("SELECT id FROM entity_source_matchers WHERE entity_type = 'mi_fixture'"
                + " AND topic = ? ORDER BY ordinal", TOPIC)) matcherIds.add(((Number) r.get(0)).longValue());
        assertThat(matcherIds).hasSize(2);

        assertThat(inlinedRows("general_mi_poly")).as("rows are still inlined before the flush").isEqualTo(4L);
        assertRows(matcherIds);   // inlined in the catalog

        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                st.execute("CALL ducklake_flush_inlined_data('lake')");
            }
        }
        assertThat(inlinedRows("general_mi_poly")).as("nothing left inlined after the flush").isZero();
        assertThat(inlinedRows("entity_mi_fixture")).isZero();
        assertRows(matcherIds);   // and read back from Parquet
        assertParquetStats();

        // counters and logs
        assertThat(meters.get("joxette.entity.matcher.conflicts").tag("entity_type", "mi_fixture").tag("topic", TOPIC)
                .counter().count()).isEqualTo(1.0);
        assertThat(meters.get("joxette.index.field.issues").tag("topic", TOPIC).tag("field", "sportId")
                .tag("reason", "coerced").counter().count()).isEqualTo(1.0);
        assertThat(conflictLog.list.stream().filter(e -> e.getLevel() == Level.WARN).count()).isEqualTo(1);
    }

    private void assertRows(List<Long> matcherIds) throws Exception {
        // per general row: entity id / matching matcher id (getObject: NULL is not 0) / status / skipped
        List<List<Object>> general = query("SELECT CAST(metadata.entities.mi_fixture AS VARCHAR),"
                + " CAST(metadata.matched.mi_fixture AS BIGINT), CAST(metadata.fields.\"status\" AS VARCHAR),"
                + " CAST(metadata.skipped AS VARCHAR) FROM lake.main.general_mi_poly ORDER BY kafka_offset");
        assertThat(general).hasSize(4);
        assertThat(general.get(0).subList(0, 3)).containsExactly("f1", matcherIds.get(0), "LIVE");
        assertThat(general.get(1).subList(0, 3)).containsExactly("f2", matcherIds.get(1), "OPEN");
        assertThat(general.get(2).subList(0, 3)).containsExactly("f3", matcherIds.get(0), "VOID");
        // the message no matcher matches still carries metadata: fields, but neither id nor matcher
        assertThat(general.get(3)).containsExactly(null, null, "X", null);
        assertThat(general.get(2).get(3)).asString().contains("sportId");
        assertThat(general.get(0).get(3)).isNull();

        assertThat(query("SELECT entity_id FROM lake.main.entity_mi_fixture ORDER BY kafka_offset").stream().map(r -> r.get(0)))
                .containsExactly("f1", "f2", "f3");

        // entity rows carry exactly their general row's metadata (entities, matched, fields, stamp, skipped)
        assertThat(query("SELECT count(*) FROM lake.main.entity_mi_fixture e JOIN lake.main.general_mi_poly g"
                + " ON e.kafka_offset = g.kafka_offset AND e.kafka_partition = g.kafka_partition"
                + " WHERE CAST(e.metadata AS VARCHAR) IS NOT DISTINCT FROM CAST(g.metadata AS VARCHAR)"
                + " AND e.metadata IS NOT NULL").get(0).get(0)).isEqualTo(3L);

        // every stamp is registered for the topic, and is 16 hex characters
        assertThat(query("SELECT count(*) FROM lake.main.general_mi_poly g WHERE NOT EXISTS (SELECT 1 FROM"
                + " metadata_index_stamps s WHERE s.topic = ? AND s.stamp = CAST(g.metadata.stamp AS VARCHAR))", TOPIC)
                .get(0).get(0)).isEqualTo(0L);
        assertThat(query("SELECT DISTINCT CAST(metadata.stamp AS VARCHAR) FROM lake.main.general_mi_poly"))
                .hasSize(1).allSatisfy(r -> assertThat((String) r.get(0)).matches("^[0-9a-f]{16}$"));

        // decode parity: the stored index agrees with what the decode path reads from the value
        String json = "TRY(json_extract_string(TRY(decode(kafka_value)), '%s'))";
        assertThat(query("SELECT count(*) FROM lake.main.general_mi_poly WHERE NOT (CAST(metadata.entities.mi_fixture AS VARCHAR)"
                + " IS NOT DISTINCT FROM COALESCE(" + json.formatted("$.fixtureId") + ", " + json.formatted("$.fixture.id") + "))")
                .get(0).get(0)).isEqualTo(0L);
        String[][] typed = {{"status", "VARCHAR", "$.status"}, {"sportId", "BIGINT", "$.sportId"},
                {"price", "DOUBLE", "$.price"}, {"inPlay", "BOOLEAN", "$.inPlay"}, {"kickoff", "TIMESTAMP", "$.kickoff"}};
        for (String[] f : typed) {
            // the coerced sportId of offset 2 is the one non-faithful value: skipped, so not expected to match
            assertThat(query("SELECT count(*) FROM lake.main.general_mi_poly WHERE NOT (TRY_CAST(CAST(metadata.fields.\""
                    + f[0] + "\" AS VARCHAR) AS " + f[1] + ") IS NOT DISTINCT FROM TRY_CAST(" + json.formatted(f[2])
                    + " AS " + f[1] + ")) AND NOT (kafka_offset = 2 AND '" + f[0] + "' = 'sportId')").get(0).get(0))
                    .as("decode parity of %s", f[0]).isEqualTo(0L);
        }
        // parity between two NULLs passes, so also require the stored values to be there
        int[] nonNull = {4, 3, 3, 3, 3};
        for (int i = 0; i < typed.length; i++) {
            assertThat(query("SELECT count(*) FROM lake.main.general_mi_poly WHERE metadata.fields.\"" + typed[i][0]
                    + "\" IS NOT NULL").get(0).get(0)).as("stored non-NULL %s", typed[i][0]).isEqualTo((long) nonNull[i]);
        }
        // typed values, including the coerced one
        List<Object> r0 = query("SELECT CAST(metadata.fields.\"sportId\" AS BIGINT), CAST(metadata.fields.\"price\" AS DOUBLE),"
                + " CAST(metadata.fields.\"inPlay\" AS BOOLEAN), CAST(metadata.fields.\"kickoff\" AS TIMESTAMP)"
                + " FROM lake.main.general_mi_poly ORDER BY kafka_offset").get(2);
        assertThat(r0.subList(0, 3)).containsExactly(12L, 3.0, true);
        assertThat(r0.get(3).toString()).startsWith("2026-01-02 03:04:07");
    }

    /** Parquet files carry shredded variant stats for the entity id, the matcher id and every field. */
    private void assertParquetStats() throws Exception {
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("\"fields\".\"status\"", "varchar");
        expected.put("\"fields\".\"sportId\"", "int64");
        expected.put("\"fields\".\"price\"", "float64");
        expected.put("\"fields\".\"inPlay\"", "boolean");
        expected.put("\"fields\".\"kickoff\"", "timestamp");
        for (String table : List.of("general_mi_poly", "entity_mi_fixture")) {
            Map<String, String> got = new HashMap<>();
            for (List<Object> r : query("SELECT DISTINCT s.variant_path, s.shredded_type"
                    + " FROM __ducklake_metadata_lake.ducklake_file_variant_stats s"
                    + " JOIN __ducklake_metadata_lake.ducklake_data_file df ON df.data_file_id = s.data_file_id"
                    + " JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = df.table_id"
                    + " WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL", table)) {
                got.put((String) r.get(0), (String) r.get(1));
            }
            assertThat(got).as(table).containsAllEntriesOf(expected)
                    .containsEntry("\"entities\".\"mi_fixture\"", "varchar")
                    .containsEntry("\"matched\".\"mi_fixture\"", "int64");
        }
    }

    private long inlinedRows(String table) {
        synchronized (duckDB) {
            return com.joxette.compaction.CassetteCatalogStats.inlinedRowCounts(duckDB).getOrDefault(table, 0L);
        }
    }

    private double rows(String outcome) {
        var c = meters.find("joxette.index.rows").tag("topic", TOPIC).tag("outcome", outcome).counter();
        return c == null ? 0 : c.count();
    }

    private Object scalar(String sql, Object... params) throws Exception {
        return query(sql, params).get(0).get(0);
    }

    /** Every statement on the shared connection runs under its monitor, as the application's own do. */
    private List<List<Object>> query(String sql, Object... params) throws Exception {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
                try (ResultSet rs = ps.executeQuery()) {
                    int cols = rs.getMetaData().getColumnCount();
                    List<List<Object>> out = new ArrayList<>();
                    while (rs.next()) {
                        List<Object> row = new ArrayList<>();
                        for (int c = 1; c <= cols; c++) row.add(rs.getObject(c));
                        out.add(row);
                    }
                    return out;
                }
            }
        }
    }

    private String url(String path) {
        return "http://localhost:" + port + "/v1" + path;
    }
}
