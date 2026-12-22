package com.joxette.it;

import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamLimits;
import com.joxette.timeline.StreamQueryExecutor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class StreamTimelineIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    static final String ORDERS = "stl.orders";
    static final String PAYMENTS = "stl.payments";
    static final String KEYS = "stl.keys";
    static final String ENTITY = "stlorder";
    static boolean seeded;
    static Throwable seedFailure;
    static Instant from;
    static Instant to;

    @LocalServerPort int port;
    @Autowired Connection duckDB;
    @Autowired @Qualifier("streamQueryExecutor") StreamQueryExecutor timelineExecutor;
    RestClient http;

    @BeforeEach
    void seed() throws Exception {
        http = RestClient.create();
        if (seeded) return;
        if (seedFailure != null) throw new IllegalStateException("seeding failed earlier", seedFailure);
        try {
            doSeed();
        } catch (Throwable t) {
            seedFailure = t;   // later tests report the first error instead of a Conflict from a half-done seed
            throw t;
        }
    }

    private void doSeed() throws Exception {
        createKafkaTopic(ORDERS, 2);
        createKafkaTopic(PAYMENTS, 1);
        createKafkaTopic(KEYS, 1);
        post("/v1/topics", Map.of("topic", ORDERS, "mode", "both", "startFrom", "earliest"));
        post("/v1/topics", Map.of("topic", PAYMENTS, "mode", "general", "startFrom", "earliest"));
        post("/v1/topics", Map.of("topic", KEYS, "mode", "general", "startFrom", "earliest"));
        post("/v1/entities", Map.of("type", ENTITY, "buckets", 256));
        post("/v1/entities/" + ENTITY + "/sources", Map.of("topic", ORDERS, "mode", "both",
                "matchers", List.of(Map.of("messageType", "order", "idSource", "value", "idExpression", "$.order_id"))));

        from = Instant.now().minusSeconds(600);
        try (KafkaProducer<String, byte[]> producer = newProducer()) {
            for (int i = 0; i < 6; i++) {
                String id = "o-" + (i % 3 + 1);
                var rec = new ProducerRecord<>(ORDERS, i % 2, id, b("{\"order_id\":\"" + id + "\",\"n\":" + i + "}"));
                rec.headers().add(new RecordHeader("__TypeId__", b(i < 3 ? "OrderCreated" : "OrderPaid")));
                producer.send(rec).get(5, TimeUnit.SECONDS);
            }
            for (int seq = 0; seq < 55; seq++) {
                producer.send(new ProducerRecord<>(PAYMENTS, 0, "p" + seq, b("{\"seq\":" + seq + "}"))).get(5, TimeUnit.SECONDS);
            }
        }
        try (KafkaProducer<String, byte[]> producer = newProducer()) {
            producer.send(new ProducerRecord<>(KEYS, 0, "order-789", b("{}"))).get(5, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(KEYS, 0, "a.b:c", b("{}"))).get(5, TimeUnit.SECONDS);
        }
        to = Instant.now().plusSeconds(600);
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stl_orders")).isGreaterThanOrEqualTo(6);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stl_payments")).isGreaterThanOrEqualTo(55);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stl_keys")).isGreaterThanOrEqualTo(2);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.entity_" + ENTITY)).isGreaterThanOrEqualTo(6);
        });
        seeded = true;
    }

    @Test
    void densityCountsPerLaneAndColour() {
        JsonNode d = get("/v1/timeline/density", Map.of("topics", List.of(ORDERS + "," + PAYMENTS), "lanesBy", List.of("topic"),
                "colourBy", List.of("header:__TypeId__"), "step", List.of("60")));

        assertThat(d.get("stepSeconds").asLong()).isEqualTo(60);
        Map<String, Long> totals = new HashMap<>();
        Map<String, Map<String, Long>> colours = new HashMap<>();
        for (JsonNode lane : d.get("lanes")) {
            String name = lane.get("lane").asText();
            totals.put(name, lane.get("total").asLong());
            long sum = 0;
            for (JsonNode bucket : lane.get("buckets")) {
                assertThat(bucket.get("t").asLong() % 60_000).isZero();
                long count = bucket.get("count").asLong();
                sum += count;
                long colourSum = 0;
                for (var e : bucket.get("byColour").properties()) {
                    colours.computeIfAbsent(name, k -> new HashMap<>()).merge(e.getKey(), e.getValue().asLong(), Long::sum);
                    colourSum += e.getValue().asLong();
                }
                assertThat(colourSum).isEqualTo(count);
            }
            assertThat(sum).as("bucket counts of lane " + name).isEqualTo(lane.get("total").asLong());
        }
        assertThat(totals).isEqualTo(Map.of(ORDERS, 6L, PAYMENTS, 55L));
        assertThat(colours.get(ORDERS)).isEqualTo(Map.of("OrderCreated", 3L, "OrderPaid", 3L));
        assertThat(colours.get(PAYMENTS)).isEqualTo(Map.of("(none)", 55L));
        assertThat(d.get("other").isNull()).isTrue();
    }

    @Test
    void foldsBeyondFiftyLanesAndKeepsPinnedOnes() {
        JsonNode d = get("/v1/timeline/density", Map.of("topics", List.of(PAYMENTS), "lanesBy", List.of("json:$.seq"),
                "pinned", List.of("never-seen"), "step", List.of("600")));

        assertThat(d.get("lanes")).hasSize(50);
        assertThat(d.get("lanes").get(0).get("lane").asText()).isEqualTo("never-seen");
        assertThat(d.get("lanes").get(0).get("total").asLong()).isZero();
        assertThat(d.get("other").get("values").asLong()).isEqualTo(6);   // 55 values, 49 kept beside the pin
        assertThat(d.get("other").get("total").asLong()).isEqualTo(6);
        assertThat(d.get("other").get("buckets")).isNotEmpty();
        long otherBuckets = 0;
        for (JsonNode b : d.get("other").get("buckets")) otherBuckets += b.get("count").asLong();
        assertThat(otherBuckets).isEqualTo(6);
        List<String> kept = new ArrayList<>();
        d.get("lanes").forEach(l -> kept.add(l.get("lane").asText()));
        assertThat(kept).doesNotHaveDuplicates();
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 55; i++) values.add(String.valueOf(i));
        values.sort(null);   // ties are broken by lane value
        List<String> expected = new ArrayList<>(List.of("never-seen"));
        expected.addAll(values.subList(0, 49));
        assertThat(kept).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    void hideFiltersApplyOnTheServer() {
        JsonNode d = get("/v1/timeline/density", Map.of("topics", List.of(ORDERS + "," + PAYMENTS), "lanesBy", List.of("topic"),
                "filter", List.of("hide:topic:" + PAYMENTS, "dim:topic:" + ORDERS), "step", List.of("60")));
        List<String> lanes = new ArrayList<>();
        d.get("lanes").forEach(l -> lanes.add(l.get("lane").asText()));
        assertThat(lanes).containsExactly(ORDERS);
    }

    @Test
    void pagesEventsWithACursorAndAttributesEntities() {
        List<JsonNode> events = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            Map<String, List<String>> params = new HashMap<>(Map.of("topics", List.of(ORDERS + "," + PAYMENTS), "limit", List.of("7")));
            if (cursor != null) params.put("cursor", List.of(cursor));
            JsonNode page = get("/v1/timeline/events", params);
            if (pages == 0) {
                assertThat(page.get("events")).hasSize(7);
                assertThat(page.get("cursor").isNull()).isFalse();
                assertThat(page.get("hasMore").asBoolean()).isTrue();
            }
            pages++;
            page.get("events").forEach(events::add);
            cursor = page.get("cursor").isNull() ? null : page.get("cursor").asText();
            assertThat(page.get("hasMore").asBoolean()).isEqualTo(cursor != null);
        } while (cursor != null);

        assertThat(pages).isEqualTo(9);
        assertThat(events).hasSize(61);
        java.util.Comparator<JsonNode> timeOrder = java.util.Comparator
                .comparing((JsonNode e) -> Instant.parse(e.get("timestamp").asText()))
                .thenComparing(e -> e.get("topic").asText())
                .thenComparingInt(e -> e.get("partition").asInt())
                .thenComparingLong(e -> e.get("offset").asLong());
        for (int i = 1; i < events.size(); i++) {
            assertThat(timeOrder.compare(events.get(i - 1), events.get(i))).as("event %d is after event %d", i, i - 1).isNegative();
        }
        List<String> paymentKeys = events.stream().filter(e -> e.get("topic").asText().equals(PAYMENTS))
                .map(e -> e.get("key").asText()).toList();
        List<String> expectedPayments = new ArrayList<>();
        for (int i = 0; i < 55; i++) expectedPayments.add("p" + i);
        assertThat(paymentKeys).containsExactlyInAnyOrderElementsOf(expectedPayments);
        List<JsonNode> orders = events.stream().filter(e -> e.get("topic").asText().equals(ORDERS)).toList();
        assertThat(orders.stream().map(e -> e.get("key").asText()).toList())
                .containsExactlyInAnyOrder("o-1", "o-1", "o-2", "o-2", "o-3", "o-3");
        for (JsonNode o : orders) {
            assertThat(o.get("entity").get("type").asText()).isEqualTo(ENTITY);
            assertThat(o.get("entity").get("id").asText()).isEqualTo(o.get("key").asText());
        }
        events.stream().filter(e -> e.get("topic").asText().equals(PAYMENTS))
                .forEach(e -> assertThat(e.get("entity").isNull()).isTrue());
        JsonNode order = events.stream().filter(e -> e.get("topic").asText().equals(ORDERS)).findFirst().orElseThrow();
        assertThat(order.get("entity").get("type").asText()).isEqualTo(ENTITY);
        assertThat(order.get("entity").get("id").asText()).startsWith("o-");
        assertThat(order.get("preview").asText()).contains("order_id");
        JsonNode payment = events.stream().filter(e -> e.get("topic").asText().equals(PAYMENTS)).findFirst().orElseThrow();
        assertThat(payment.get("entity").isNull()).isTrue();
    }

    @Test
    void realKafkaKeysRoundTripThroughEvents() {
        JsonNode page = get("/v1/timeline/events", Map.of("topics", List.of(KEYS)));
        List<String> keys = new ArrayList<>();
        page.get("events").forEach(e -> keys.add(e.get("key").asText()));
        assertThat(keys).containsExactly("order-789", "a.b:c");
        // and a key find returns the same raw key
        JsonNode found = get("/v1/timeline/events", Map.of("topics", List.of(KEYS), "find", List.of("key:a.b:c")));
        assertThat(found.get("events")).hasSize(1);
        assertThat(found.get("events").get(0).get("key").asText()).isEqualTo("a.b:c");
    }

    @Test
    void readsAnEntitySource() {
        JsonNode page = get("/v1/timeline/events", Map.of("entity", List.of(ENTITY + ":o-1")));
        assertThat(page.get("events")).hasSize(2);
        page.get("events").forEach(e -> {
            assertThat(e.get("lane").asText()).isEqualTo(ORDERS);
            assertThat(e.get("entity").get("id").asText()).isEqualTo("o-1");
        });
        JsonNode found = get("/v1/timeline/events", Map.of("topics", List.of(ORDERS), "find", List.of("entity:o-2")));
        assertThat(found.get("events")).hasSize(2);
    }

    @Test
    void valuesFilteredByMessageTypeOnAnEntityTypeSource() {
        // the SOL editor's value menu: an entity-type source narrowed to one event (message type)
        JsonNode matching = get("/v1/timeline/values", Map.of("entityType", List.of(ENTITY), "dim", List.of("key"),
                "filter", List.of("only:messageType:order"), "from", List.of(from.toString()), "to", List.of(to.toString())));
        List<String> keys = new ArrayList<>();
        matching.get("values").forEach(v -> keys.add(v.get("value").asText()));
        assertThat(keys).containsExactlyInAnyOrder("o-1", "o-2", "o-3");

        JsonNode other = get("/v1/timeline/values", Map.of("entityType", List.of(ENTITY), "dim", List.of("key"),
                "filter", List.of("only:messageType:nothing"), "from", List.of(from.toString()), "to", List.of(to.toString())));
        assertThat(other.get("values")).isEmpty();
    }

    @Test
    void rejectsUnknownTopicsAndBadPaths() {
        assertThatThrownBy(() -> get("/v1/timeline/density", Map.of("topics", List.of("stl.nope"), "step", List.of("60"))))
                .isInstanceOf(HttpClientErrorException.NotFound.class);
        assertThatThrownBy(() -> get("/v1/timeline/density", Map.of("topics", List.of(ORDERS),
                "lanesBy", List.of("json:$.a') OR 1=1 --"), "step", List.of("60"))))
                .isInstanceOf(HttpClientErrorException.BadRequest.class)
                .hasMessageContaining("ERR_VALIDATION");
        // a day at a 1 s step is 86,400 buckets: more than 2,000 is a 400, not a clamp
        UriComponentsBuilder day = UriComponentsBuilder.fromUriString("http://localhost:" + port + "/v1/timeline/density")
                .queryParam("topics", ORDERS).queryParam("step", "1")
                .queryParam("from", from.toString()).queryParam("to", from.plusSeconds(86_400).toString());
        assertThatThrownBy(() -> http.get().uri(day.encode().build().toUri()).retrieve().body(JsonNode.class))
                .isInstanceOf(HttpClientErrorException.BadRequest.class)
                .hasMessageContaining("2000");
    }

    @Test
    void solHintsAnswerWhileEveryTimelineThreadIsBusy() {
        CancelToken stop = new CancelToken();
        Deadline deadline = Deadline.in(Duration.ofMinutes(2));
        CountDownLatch running = new CountDownLatch(StreamLimits.MAX_CONCURRENT_QUERIES);
        CountDownLatch release = new CountDownLatch(1);
        try {
            for (int i = 0; i < StreamLimits.MAX_CONCURRENT_QUERIES; i++) {
                Thread.startVirtualThread(() -> timelineExecutor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                    running.countDown();
                    try {
                        return release.await(2, TimeUnit.MINUTES);
                    } catch (InterruptedException e) {
                        return false;
                    }
                }, deadline, stop));
            }
            await().atMost(Duration.ofSeconds(20)).until(() -> running.getCount() == 0);

            JsonNode hints = get("/v1/cassettes/entities/" + ENTITY + "/sol-hints", Map.of());

            assertThat(hints.get("events")).isNotEmpty();
            assertThat(release.getCount()).isEqualTo(1);
        } finally {
            release.countDown();
        }
    }

    // ------------------------------------------------------------------ helpers

    JsonNode get(String path, Map<String, List<String>> params) {
        UriComponentsBuilder b = UriComponentsBuilder.fromUriString("http://localhost:" + port + path)
                .queryParam("from", from.toString()).queryParam("to", to.toString());
        params.forEach((k, vs) -> vs.forEach(v -> b.queryParam(k, v)));
        return http.get().uri(b.encode().build().toUri()).retrieve().body(JsonNode.class);
    }

    void post(String path, Object body) {
        http.post().uri("http://localhost:" + port + path).body(body).retrieve().toBodilessEntity();
    }

    static void createKafkaTopic(String topic, int partitions) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get(10, TimeUnit.SECONDS);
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
