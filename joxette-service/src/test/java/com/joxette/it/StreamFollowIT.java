package com.joxette.it;

import com.joxette.support.DuckDBTestSupport;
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
import org.springframework.web.util.UriComponentsBuilder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class StreamFollowIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.replay.follow.heartbeat-seconds", () -> "1");
    }

    static final String A = "stf.a";
    static final String B = "stf.b";
    final ObjectMapper json = new ObjectMapper();

    @LocalServerPort int port;
    @Autowired Connection duckDB;

    /** One SSE connection; collects (event name, data) pairs on a virtual thread. */
    final class Sse implements AutoCloseable {
        final HttpClient client = HttpClient.newHttpClient();
        final List<Map.Entry<String, JsonNode>> events = new CopyOnWriteArrayList<>();
        final Thread reader;

        Sse(String query) {
            HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/timeline/follow?" + query))
                    .header("Accept", "text/event-stream").timeout(Duration.ofMinutes(2)).build();
            reader = Thread.ofVirtual().start(() -> {
                try {
                    HttpResponse<java.util.stream.Stream<String>> res = client.send(req, HttpResponse.BodyHandlers.ofLines());
                    String[] name = {"message"};
                    res.body().forEach(line -> {
                        if (line.startsWith("event:")) name[0] = line.substring(6).trim();
                        else if (line.startsWith("data:")) events.add(Map.entry(name[0], json.readTree(line.substring(5).trim())));
                        else if (line.isEmpty()) name[0] = "message";
                    });
                } catch (Exception ignored) {
                    // closed by the test
                }
            });
        }

        List<JsonNode> named(String name) {
            return events.stream().filter(e -> e.getKey().equals(name)).map(Map.Entry::getValue).toList();
        }

        @Override
        public void close() {
            client.shutdownNow();
            try {
                reader.join(Duration.ofSeconds(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void oneConnectionCarriesBothTopicsLaneStatusAndTheGapIsFilledAfterReconnect() throws Exception {
        createKafkaTopic(A);
        createKafkaTopic(B);
        RestClient http = RestClient.create();
        String base = "http://localhost:" + port;
        http.post().uri(base + "/v1/topics").body(Map.of("topic", A, "mode", "general", "startFrom", "earliest")).retrieve().toBodilessEntity();
        http.post().uri(base + "/v1/topics").body(Map.of("topic", B, "mode", "general", "startFrom", "earliest")).retrieve().toBodilessEntity();
        try (var producer = newProducer()) {
            producer.send(new ProducerRecord<>(A, "warm", b("{}"))).get(5, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(B, "warm", b("{}"))).get(5, TimeUnit.SECONDS);
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stf_a")).isGreaterThanOrEqualTo(1);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stf_b")).isGreaterThanOrEqualTo(1);
        });

        Instant lastSeen;
        try (Sse sse = new Sse("topics=" + A + "," + B + "&lanesBy=topic")) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(sse.named("lane-status"))
                    .extracting(n -> n.get("topic").asText() + ":" + n.get("state").asText())
                    .contains(A + ":recording", B + ":recording"));

            try (var producer = newProducer()) {
                producer.send(new ProducerRecord<>(A, "a1", b("{\"n\":1}"))).get(5, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(B, "b1", b("{\"n\":2}"))).get(5, TimeUnit.SECONDS);
            }
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(sse.named("event"))
                    .extracting(e -> e.get("lane").asText()).contains(A, B));
            try (var producer = newProducer()) {
                producer.send(new ProducerRecord<>(A, "order-789", b("{\"n\":3}"))).get(5, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(B, "a.b:c", b("{\"n\":4}"))).get(5, TimeUnit.SECONDS);
            }
            // raw keys survive the follow encoding unchanged
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(sse.named("event"))
                    .extracting(e -> e.get("lane").asText() + "/" + e.get("key").asText())
                    .contains(A + "/order-789", B + "/a.b:c"));

            http.post().uri(base + "/v1/topics/" + A + "/pause").retrieve().toBodilessEntity();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(sse.named("lane-status"))
                    .extracting(n -> n.get("topic").asText() + ":" + n.get("state").asText())
                    .contains(A + ":paused"));

            lastSeen = sse.named("event").stream().map(e -> Instant.parse(e.get("timestamp").asText()))
                    .max(Instant::compareTo).orElseThrow();
        }

        // disconnected: these two are missed by the stream
        try (var producer = newProducer()) {
            producer.send(new ProducerRecord<>(B, "gap1", b("{\"gap\":1}"))).get(5, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(B, "gap2", b("{\"gap\":2}"))).get(5, TimeUnit.SECONDS);
        }
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stf_b")).isGreaterThanOrEqualTo(4));

        try (Sse again = new Sse("topics=" + A + "," + B + "&lanesBy=topic")) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(again.named("lane-status"))
                    .extracting(n -> n.get("topic").asText() + ":" + n.get("state").asText())
                    .contains(A + ":paused", B + ":recording"));
            // events are live-only: the gap is not replayed on the stream
            assertThat(again.named("event")).extracting(e -> e.get("key").asText()).doesNotContain("gap1", "gap2");
            // the client's gap fill: GET /events from the last event it saw
            URI uri = UriComponentsBuilder.fromUriString(base + "/v1/timeline/events")
                    .queryParam("topics", A + "," + B)
                    .queryParam("from", lastSeen.toString())
                    .queryParam("to", Instant.now().plusSeconds(60).toString())
                    .encode().build().toUri();
            JsonNode page = http.get().uri(uri).retrieve().body(JsonNode.class);
            assertThat(page.get("events")).extracting(e -> e.get("key").asText()).contains("gap1", "gap2");
        }
    }

    static void createKafkaTopic(String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    static KafkaProducer<String, byte[]> newProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }

    static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
