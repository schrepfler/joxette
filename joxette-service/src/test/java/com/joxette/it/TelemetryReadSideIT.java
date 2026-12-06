package com.joxette.it;

import com.joxette.telemetry.read.support.TelemetryTestServer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

/**
 * Joxette's read side against a real joxette-telemetry server in this JVM: data is exported
 * with the OTel SDK straight into the server's OTLP receiver, then read back through
 * /v1/telemetry over Quack. Ordered: the last test stops and restarts the server.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TelemetryReadSideIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    static TelemetryTestServer telemetry;
    static final HttpClient HTTP = HttpClient.newHttpClient();
    static final JsonMapper JSON = JsonMapper.builder().build();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        try {
            telemetry = TelemetryTestServer.start(Files.createTempDirectory("telemetry-read-it"));
        } catch (Exception e) {
            throw new IllegalStateException("telemetry server failed to start", e);
        }
        registry.add("joxette.telemetry.query.enabled", () -> "true");
        registry.add("joxette.telemetry.query.endpoint", telemetry::quackEndpoint);
        registry.add("joxette.telemetry.query.token", () -> TelemetryTestServer.QUERY_TOKEN);
    }

    @AfterAll
    static void stopTelemetry() {
        if (telemetry != null) telemetry.close();
    }

    @LocalServerPort int port;

    String base() {
        return "http://localhost:" + port + "/v1/telemetry";
    }

    @Test
    @Order(1)
    void seriesReturnsTheCounterRateFromTheLake() throws Exception {
        exportWritten("orders", 100);
        Instant now = Instant.now();
        String url = base() + "/metrics/series?name=joxette.messages.written&tags=topic%3Dorders&step=10"
                + "&from=" + now.minus(Duration.ofMinutes(5)) + "&to=" + now.plus(Duration.ofMinutes(1));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode body = getJson(url, 200);
            assertThat(body.get("kind").asText()).isEqualTo("COUNTER");
            List<Double> values = new ArrayList<>();
            body.get("buckets").forEach(b -> { if (!b.get("value").isNull()) values.add(b.get("value").asDouble()); });
            assertThat(values).isNotEmpty();
            // 100 records in one 10 s bucket; the shutdown export repeats the cumulative 100 (delta 0)
            assertThat(values.stream().mapToDouble(Double::doubleValue).sum()).isCloseTo(10.0, within(0.01));
        });
    }

    @Test
    @Order(2)
    void oneMetricsStreamPushesTaggedBucketsForEverySeriesAfterAnExport() throws Exception {
        String first = "joxette.messages.written|topic=stream-it|10";
        String second = "joxette.messages.written|topic=stream-it-2|10";
        List<String> lines = openStream(base() + "/metrics/stream?series=" + enc(first) + "&series=" + enc(second));

        // the initial (empty) tick has passed: the pushes below come from snapshot change -> re-query
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(lines).anySatisfy(l -> assertThat(l).startsWith(":heartbeat")));

        exportWritten("stream-it", 42);
        exportWritten("stream-it-2", 7);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(lines)
                .anySatisfy(l -> assertThat(l).startsWith("data:").contains("\"series\":\"" + first + "\""))
                .anySatisfy(l -> assertThat(l).startsWith("data:").contains("\"series\":\"" + second + "\"")));
        assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:bucket"));

        // the pushed value is the true rate (42 records in a 10 s bucket, 7 in the other), and the
        // live point equals the history point for the same bucket
        assertPushedBucketEqualsHistory(lines, first, "stream-it", 4.2);
        assertPushedBucketEqualsHistory(lines, second, "stream-it-2", 0.7);
    }

    private void assertPushedBucketEqualsHistory(List<String> lines, String series, String topic, double expected) throws Exception {
        JsonNode pushed = null;
        for (String l : List.copyOf(lines)) {
            if (!l.startsWith("data:") || !l.contains("\"series\":\"" + series + "\"")) continue;
            JsonNode n = JSON.readTree(l.substring("data:".length()));
            if (n.get("value") != null && !n.get("value").isNull()) pushed = n;
        }
        assertThat(pushed).as("a non-null bucket pushed for " + series).isNotNull();
        assertThat(pushed.get("value").asDouble()).isCloseTo(expected, within(0.001));

        Instant t = Instant.parse(pushed.get("t").asText());
        String url = base() + "/metrics/series?name=joxette.messages.written&tags=topic%3D" + topic + "&step=10"
                + "&from=" + t.minus(Duration.ofSeconds(30)) + "&to=" + t.plus(Duration.ofSeconds(30));
        JsonNode history = getJson(url, 200);
        JsonNode match = null;
        for (JsonNode b : history.get("buckets")) {
            if (Instant.parse(b.get("t").asText()).equals(t)) match = b;
        }
        assertThat(match).as("history bucket at " + t).isNotNull();
        assertThat(match.get("value").asDouble()).isCloseTo(pushed.get("value").asDouble(), within(0.001));
    }

    @Test
    @Order(3)
    void traceTreeAndTraceListComeFromTheLake() throws Exception {
        String traceId = exportWriteTrace("orders", "general_orders");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode trace = getJson(base() + "/traces/" + traceId, 200);
            JsonNode root = trace.get("roots").get(0);
            assertThat(root.get("name").asText()).isEqualTo("joxette.batch");
            assertThat(root.get("children").get(0).get("name").asText()).isEqualTo("joxette.write");
        });

        Instant now = Instant.now();
        JsonNode list = getJson(base() + "/traces?from=" + now.minus(Duration.ofMinutes(10)) + "&to=" + now.plus(Duration.ofMinutes(1)), 200);
        List<String> ids = new ArrayList<>();
        list.forEach(t -> ids.add(t.get("traceId").asText()));
        assertThat(ids).contains(traceId);
    }

    @Test
    @Order(4)
    void flowHasInstanceTopicAndTableEdges() {
        Instant now = Instant.now();
        String url = base() + "/flow?from=" + now.minus(Duration.ofMinutes(10)) + "&to=" + now.plus(Duration.ofMinutes(1));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode flow = getJson(url, 200);
            List<String> edges = new ArrayList<>();
            flow.get("edges").forEach(e -> edges.add(e.get("id").asText()));
            assertThat(edges).contains("instance:it-node->topic:orders", "topic:orders->table:general_orders");
        });
    }

    @Test
    @Order(5)
    void flowStreamSendsTheCurrentGraph() {
        List<String> lines = openStream(base() + "/flow/stream");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:flow")));
    }

    @Test
    @Order(6)
    void anOutageIs503AndUnavailableThenAvailableAfterRecovery() throws Exception {
        List<String> lines = openStream(base() + "/flow/stream");
        List<String> metrics = openStream(base() + "/metrics/stream?series=" + enc("joxette.messages.written|topic=orders|10")
                + "&series=" + enc("joxette.consumer.lag||10"));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:flow")));

        telemetry.stopServer();
        try {
            // quack_stop leaves an already-open keep-alive connection serving one more request
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                Instant now = Instant.now();
                HttpResponse<String> r = get(base() + "/flow?from=" + now.minus(Duration.ofMinutes(1)) + "&to=" + now);
                assertThat(r.statusCode()).as(r.body()).isEqualTo(503);
                assertThat(JSON.readTree(r.body()).get("errorCode").asText()).isEqualTo("ERR_UPSTREAM_UNAVAILABLE");
            });
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:unavailable")));
        } finally {
            // quack_stop leaves an open keep-alive connection holding the lake until the client drops it
            await().atMost(Duration.ofSeconds(30)).ignoreExceptions().until(() -> {
                telemetry.startServer();
                return true;
            });
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:available"));
            assertThat(metrics).anySatisfy(l -> assertThat(l).startsWith("event:available"));
        });
        // two keys on one connection, one connection-wide outage signal each way
        assertThat(metrics).filteredOn(l -> l.startsWith("event:unavailable")).hasSize(1);
        assertThat(metrics).filteredOn(l -> l.startsWith("event:available")).hasSize(1);
    }

    @Test
    @Order(7)
    void aBadMetricsStreamRequestIsProblemJsonEvenWhenTheClientAsksForEventStream() throws Exception {
        HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder(URI.create(base() + "/metrics/stream?series="))
                .header("Accept", "text/event-stream").build(), HttpResponse.BodyHandlers.ofString());
        assertThat(r.statusCode()).as(r.body()).isEqualTo(400);
        assertThat(r.headers().firstValue("Content-Type").orElse("")).startsWith("application/problem+json");
        assertThat(JSON.readTree(r.body()).get("errorCode").asText()).isEqualTo("ERR_VALIDATION");
    }

    // ---- helpers ----

    private static void exportWritten(String topic, long records) throws Exception {
        try (SdkMeterProvider meters = telemetry.meterProvider("it-node")) {
            meters.get("it").counterBuilder("joxette.messages.written").build()
                    .add(records, Attributes.of(AttributeKey.stringKey("topic"), topic));
            TelemetryTestServer.forceFlush(meters);
        }
        telemetry.flush();
    }

    private static String exportWriteTrace(String topic, String tables) throws Exception {
        String traceId;
        try (SdkTracerProvider tracing = telemetry.tracerProvider("it-node")) {
            Tracer tracer = tracing.get("it");
            Span batch = tracer.spanBuilder("joxette.batch").setAttribute("topic", topic).startSpan();
            Span write = tracer.spanBuilder("joxette.write").setParent(Context.root().with(batch))
                    .setAttribute("topic", topic).setAttribute("tables", tables).startSpan();
            write.end();
            batch.end();
            traceId = batch.getSpanContext().getTraceId();
            assertThat(tracing.forceFlush().join(10, TimeUnit.SECONDS).isSuccess()).isTrue();
        }
        telemetry.flush();
        return traceId;
    }

    private static String enc(String seriesKey) {
        return URLEncoder.encode(seriesKey, StandardCharsets.UTF_8);
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).header("Accept", "application/json").build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static JsonNode getJson(String url, int expectedStatus) throws Exception {
        HttpResponse<String> r = get(url);
        assertThat(r.statusCode()).as(r.body()).isEqualTo(expectedStatus);
        return JSON.readTree(r.body());
    }

    /** Collects SSE lines on a virtual thread until the connection ends. */
    private static List<String> openStream(String url) {
        List<String> lines = new CopyOnWriteArrayList<>();
        Thread.ofVirtual().name("sse-" + url).start(() -> {
            try {
                HttpResponse<java.util.stream.Stream<String>> r = HTTP.send(
                        HttpRequest.newBuilder(URI.create(url)).header("Accept", "text/event-stream").build(),
                        HttpResponse.BodyHandlers.ofLines());
                r.body().forEach(lines::add);
            } catch (Exception e) {
                lines.add("#closed " + e);
            }
        });
        return lines;
    }
}
