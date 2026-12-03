package com.joxette.it;

import com.joxette.telemetry.TelemetryShutdownFlush;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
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
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Real OTel SDK + Micrometer bridge, spans captured in memory:
 *  - a recorded batch is one trace: joxette.batch → joxette.route, joxette.write (drain VT);
 *  - a producer traceparent becomes a link on joxette.batch;
 *  - POST /v1/compaction/trigger → joxette.compaction descends from the HTTP server span (via the
 *    traceparent carried through the Pekko singleton; Spring Security's span sits in between);
 *  - with OTLP on, /actuator/prometheus still serves every metric the PrometheusRule alerts use.
 * The OTLP endpoint points at a closed port: export failures must not affect the app.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
@AutoConfigureTracing
@AutoConfigureMetrics
// Close the OTLP-at-localhost:1 context when this class finishes, not at JVM exit.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class TelemetryTracingIT {

    private static final String TOPIC = "telemetry.tracing.it";
    private static final String PRODUCER_TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.telemetry.otlp.enabled", () -> "true");
        registry.add("joxette.telemetry.otlp.endpoint", () -> "http://localhost:1");
    }

    @TestConfiguration
    static class SpanCapture {
        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @LocalServerPort
    int port;

    @Autowired
    InMemorySpanExporter spans;

    @Autowired
    ApplicationContext context;

    private final RestClient rest = RestClient.create();

    private String url(String path) {
        return "http://localhost:" + port + path;
    }

    @Test
    void recordedBatch_isOneTrace_withProducerLink() throws Exception {
        createKafkaTopic(TOPIC);
        rest.post().uri(url("/v1/topics")).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("topic", TOPIC, "mode", "general", "startFrom", "earliest"))
                .retrieve().toBodilessEntity();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, "k", "{}".getBytes(StandardCharsets.UTF_8));
            record.headers().add("traceparent",
                    ("00-" + PRODUCER_TRACE + "-00f067aa0ba902b7-01").getBytes(StandardCharsets.UTF_8));
            producer.send(record).get();
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            SpanData batch = only("joxette.batch");
            SpanData write = only("joxette.write");
            SpanData route = only("joxette.route");

            assertThat(write.getTraceId()).isEqualTo(batch.getTraceId());
            assertThat(write.getParentSpanId()).isEqualTo(batch.getSpanId());
            assertThat(route.getParentSpanId()).isEqualTo(batch.getSpanId());
            assertThat(batch.getAttributes().asMap().toString()).contains("topic=" + TOPIC);
            assertThat(batch.getLinks()).anySatisfy(link ->
                    assertThat(link.getSpanContext().getTraceId()).isEqualTo(PRODUCER_TRACE));
        });
    }

    @Test
    void restTriggeredCompaction_descendsFromHttpRequestSpan() {
        rest.post().uri(url("/v1/compaction/trigger")).contentType(MediaType.APPLICATION_JSON)
                .body("{}").retrieve().toBodilessEntity();

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            SpanData compaction = only("joxette.compaction");
            List<SpanData> trace = spans.getFinishedSpanItems().stream()
                    .filter(s -> s.getTraceId().equals(compaction.getTraceId())).toList();
            SpanData http = trace.stream()
                    .filter(s -> s.getKind() == SpanKind.SERVER)
                    .findFirst().orElseThrow(() -> new AssertionError(
                            "no SERVER span in compaction trace:\n" + describeTrace(compaction.getTraceId())));

            // Spring Security wraps the controller in a "secured request" span, so the HTTP server
            // span is the compaction span's ancestor rather than its direct parent.
            assertThat(ancestorIds(compaction, trace))
                    .as("compaction ancestors; spans in trace:%n%s", describeTrace(compaction.getTraceId()))
                    .contains(http.getSpanId());
            assertThat(http.getName()).containsIgnoringCase("post").contains("/v1/compaction/trigger");
            assertThat(compaction.getAttributes().asMap().toString())
                    .contains("joxette.maintenance=true").contains("trigger=manual");
        });
    }

    @Test
    void prometheusStillServesAlertMetrics_andShutdownFlushIsRegistered() throws Exception {
        createKafkaTopic(TOPIC + ".prom");
        rest.post().uri(url("/v1/topics")).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("topic", TOPIC + ".prom", "mode", "general"))
                .retrieve().toBodilessEntity();

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            String scrape = rest.get().uri(url("/actuator/prometheus")).retrieve().body(String.class);
            assertThat(scrape).contains("joxette_consumer_lag", "joxette_write_channel_depth", "joxette_sink_state");
        });
        assertThat(context.getBeansOfType(TelemetryShutdownFlush.class)).hasSize(1);
    }

    /**
     * The recorder discovers partitions when the topic is registered; a topic that doesn't exist yet in
     * Kafka gets zero per-partition recorders (and no consumer-lag gauge), so create it first.
     */
    private static void createKafkaTopic(String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    /** Span ids from {@code span}'s parent up to the root, following parent ids within {@code trace}. */
    private static List<String> ancestorIds(SpanData span, List<SpanData> trace) {
        Map<String, SpanData> byId = trace.stream().collect(Collectors.toMap(SpanData::getSpanId, s -> s));
        List<String> ancestors = new ArrayList<>();
        String parent = span.getParentSpanId();
        while (byId.containsKey(parent) && !ancestors.contains(parent)) {
            ancestors.add(parent);
            parent = byId.get(parent).getParentSpanId();
        }
        return ancestors;
    }

    private String describeTrace(String traceId) {
        return spans.getFinishedSpanItems().stream()
                .filter(s -> s.getTraceId().equals(traceId))
                .map(s -> s.getSpanId() + " parent=" + s.getParentSpanId() + " kind=" + s.getKind()
                        + " name=" + s.getName() + " attrs=" + s.getAttributes().asMap())
                .collect(Collectors.joining("\n"));
    }

    private SpanData only(String name) {
        List<SpanData> matching = spans.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals(name)).toList();
        assertThat(matching).as("finished spans named " + name).isNotEmpty();
        return matching.getFirst();
    }
}
