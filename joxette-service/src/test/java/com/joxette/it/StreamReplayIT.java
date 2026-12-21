package com.joxette.it;

import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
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
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code POST /streams/{id}/replay-to-topic}: a type-wide stream with SOL and a window is
 * replayed over SSE into a Testcontainers Kafka topic; only the matching entity's messages
 * arrive, in scheduled order.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class StreamReplayIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    private static final String TYPE = "order";
    private static final String SOURCE_TOPIC = "stream.replay.source";
    private static final String TARGET_TOPIC = "stream.replay.target";
    private static final String STREAM_ID = "replay-it";
    private static final Instant T0 = Instant.parse("2025-02-01T10:00:00Z");

    @LocalServerPort
    int port;

    @Autowired
    Connection duckDB;

    private RestClient rest;
    private String baseUrl;
    private long offset;

    @BeforeEach
    void setUp() throws Exception {
        rest = RestClient.create();
        baseUrl = "http://localhost:" + port + "/v1";
        try (Statement st = duckDB.createStatement()) {
            st.execute("""
                    INSERT INTO entity_type_configs (entity_type, bucket_count, created_at)
                    VALUES ('order', 256, now())
                    ON CONFLICT (entity_type) DO NOTHING
                    """);
        }
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        try (Statement st = duckDB.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_order WHERE topic = '" + SOURCE_TOPIC + "'");
        }
        rest.delete().uri(baseUrl + "/streams/" + STREAM_ID)
                .exchange((req, res) -> res.getStatusCode());
    }

    private void row(String id, String type, Instant ts) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, id, DuckDBTestSupport.bucketOf(duckDB, TYPE, id), type,
                SOURCE_TOPIC, 0, offset++, ts, Instant.now(), id,
                ("{\"id\":\"" + id + "\",\"t\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void replaysTheMatchingEntitiesOnTheSolSchedule() throws Exception {
        createKafkaTopic(TARGET_TOPIC, 1);
        row("m1", "a", T0);
        row("m1", "b", T0.plusSeconds(60));
        row("u1", "a", T0.plusSeconds(5));          // never reaches b: filtered out
        row("u1", "c", T0.plusSeconds(6));
        row("m2", "a", T0.plusSeconds(10));
        row("m2", "b", T0.plusSeconds(20));
        row("m3", "a", T0.minusSeconds(3600));     // before the window
        row("m3", "b", T0.minusSeconds(3500));

        rest.post().uri(baseUrl + "/streams")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "id", STREAM_ID,
                        "name", "Replay IT",
                        "entityType", TYPE,
                        "source", Map.of("from", T0.toString(), "to", T0.plus(Duration.ofDays(1)).toString()),
                        "sol", "match A(a) >> B(b)\nfilter MATCHED"))
                .retrieve().toBodilessEntity();

        String sse = rest.post().uri(baseUrl + "/streams/" + STREAM_ID + "/replay-to-topic?speed=1000")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .body(Map.of("targetTopic", TARGET_TOPIC))
                .retrieve().body(String.class);

        List<String> events = sse.lines().filter(l -> l.startsWith("data:")).toList();
        assertThat(events).isNotEmpty();
        assertThat(events.getLast()).contains("\"status\":\"completed\"").contains("\"sentCount\":4");

        List<ConsumerRecord<String, byte[]>> consumed = consumeTarget(TARGET_TOPIC, 4, Duration.ofSeconds(15));
        assertThat(consumed).extracting(r -> r.key() + ":" + new String(r.value(), StandardCharsets.UTF_8))
                .containsExactly(
                        "m1:{\"id\":\"m1\",\"t\":\"a\"}",
                        "m2:{\"id\":\"m2\",\"t\":\"a\"}",
                        "m2:{\"id\":\"m2\",\"t\":\"b\"}",
                        "m1:{\"id\":\"m1\",\"t\":\"b\"}");
    }

    // -------------------------------------------------------------------------
    // Kafka helpers
    // -------------------------------------------------------------------------

    private static void createKafkaTopic(String topic, int partitions) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
        }
    }

    private static List<ConsumerRecord<String, byte[]>> consumeTarget(String topic, int expected, Duration timeout) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "stream-replay-it-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        List<ConsumerRecord<String, byte[]>> collected = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (collected.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(collected::add);
            }
        }
        return collected;
    }
}
