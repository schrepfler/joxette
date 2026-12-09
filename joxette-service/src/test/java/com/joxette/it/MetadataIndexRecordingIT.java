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
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Spec 13 end-to-end: two matchers per type (ids in different fields), indexed fields, one conflicting message. */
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

    @Test
    void recordsIdsFromEitherMatcher_indexesFields_andCountsTheConflict() throws Exception {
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
                .body(List.of(Map.of("name", "status", "source", "value", "expression", "$.status", "type", "string")))
                .retrieve().toBodilessEntity();
        // the source mapping reaches the router through an async config event: wait until the plan shows it
        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(100)).untilAsserted(() ->
                assertThat(rest.get().uri(url("/topics/" + TOPIC + "/index")).retrieve().body(String.class))
                        .contains("\"type\":\"mi_fixture\"").contains("\"name\":\"status\""));

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
            for (String v : List.of("{\"fixtureId\":\"f1\",\"status\":\"LIVE\"}",
                                    "{\"fixture\":{\"id\":\"f2\"},\"status\":\"OPEN\"}",
                                    "{\"fixtureId\":\"f3\",\"fixture\":{\"id\":\"f4\"},\"status\":\"VOID\"}")) {
                producer.send(new ProducerRecord<>(TOPIC, "k", v.getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS);
            }
        }

        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM lake.main.general_mi_poly WHERE metadata IS NOT NULL")) {
                rs.next();
                assertThat(rs.getLong(1)).isEqualTo(3);
            }
        });

        List<Long> matcherIds = new java.util.ArrayList<>();   // in ordinal order: [$.fixtureId, $.fixture.id]
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT id FROM entity_source_matchers WHERE entity_type = 'mi_fixture'"
                     + " AND topic = '" + TOPIC + "' ORDER BY ordinal")) {
            while (rs.next()) matcherIds.add(rs.getLong(1));
        }
        assertThat(matcherIds).hasSize(2);
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT CAST(metadata.entities.mi_fixture AS VARCHAR) AS id,"
                     + " CAST(metadata.matched.mi_fixture AS BIGINT) AS matcher,"
                     + " CAST(metadata.fields.\"status\" AS VARCHAR) AS status FROM lake.main.general_mi_poly ORDER BY kafka_offset")) {
            List<String> rows = new java.util.ArrayList<>();
            while (rs.next()) rows.add(rs.getString("id") + "/" + rs.getLong("matcher") + "/" + rs.getString("status"));
            // the matcher that matched each message, by id: f3 also matches the second matcher (a conflict), the first wins
            assertThat(rows).containsExactly("f1/" + matcherIds.get(0) + "/LIVE", "f2/" + matcherIds.get(1) + "/OPEN",
                    "f3/" + matcherIds.get(0) + "/VOID");
        }
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT entity_id FROM lake.main.entity_mi_fixture ORDER BY kafka_offset")) {
            List<String> ids = new java.util.ArrayList<>();
            while (rs.next()) ids.add(rs.getString(1));
            assertThat(ids).containsExactly("f1", "f2", "f3");
        }
        assertThat(meters.get("joxette.entity.matcher.conflicts").tag("entity_type", "mi_fixture").tag("topic", TOPIC)
                .counter().count()).isEqualTo(1.0);
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM metadata_index_stamps WHERE topic = '" + TOPIC + "'")) {
            rs.next();
            assertThat(rs.getLong(1)).isGreaterThanOrEqualTo(1);
        }
    }

    private String url(String path) {
        return "http://localhost:" + port + "/v1" + path;
    }
}
