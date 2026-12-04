package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import com.joxette.telemetry.server.support.TelemetryClient;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TelemetryServerIT {

    static final String INGEST = "ingest-token-0123456789";
    static final String QUERY = "query-token-0123456789";

    @TempDir Path dir;
    int otlpPort;
    int quackPort;
    TelemetryServer server;

    @BeforeEach
    void start() throws Exception {
        otlpPort = FreePorts.next();
        quackPort = FreePorts.next();
        server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST,
                "TELEMETRY_QUERY_TOKEN", QUERY)));
    }

    @AfterEach
    void stop() {
        server.close();
    }

    @Test
    void spansSentWithTheIngestTokenAreQueryableOverQuack() throws Exception {
        String traceId = sendSpan("joxette.compaction", INGEST);
        server.flush();

        try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, QUERY)) {
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(client.strings("SELECT name FROM tel.tlake.main.otlp_traces WHERE trace_id = '" + traceId + "'"))
                            .containsExactly("joxette.compaction"));
            assertThat(client.strings("SELECT span_attributes->>'$.\"joxette.maintenance\"' FROM tel.tlake.main.otlp_traces WHERE trace_id = '" + traceId + "'"))
                    .containsExactly("true");
        }
    }

    @Test
    void requestsWithoutTheIngestTokenAreRejected() throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + otlpPort + "/v1/traces"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"resourceSpans\":[]}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(401);
    }

    @Test
    void closeCommitsBufferedSpansBeforeStopping() throws Exception {
        String traceId = sendSpan("joxette.retention", INGEST);
        server.close();                                    // otlp_stop() must seal what was buffered

        server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST,
                "TELEMETRY_QUERY_TOKEN", QUERY)));
        try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, QUERY)) {
            assertThat(client.count("SELECT count(*) FROM tel.tlake.main.otlp_traces WHERE trace_id = '" + traceId + "'"))
                    .isEqualTo(1);
        }
    }

    private String sendSpan(String name, String token) {
        OtlpHttpSpanExporter exporter = OtlpHttpSpanExporter.builder()
                .setEndpoint("http://localhost:" + otlpPort + "/v1/traces")
                .addHeader("Authorization", "Bearer " + token)
                .build();
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .setResource(Resource.create(Attributes.builder().put("service.name", "joxette").build()))
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
        try {
            Tracer tracer = provider.get("it");
            Span span = tracer.spanBuilder(name).setAttribute("joxette.maintenance", "true").startSpan();
            String traceId = span.getSpanContext().getTraceId();
            span.end();
            CompletableResultCode flushed = provider.forceFlush().join(10, TimeUnit.SECONDS);
            assertThat(flushed.isSuccess()).as("export accepted").isTrue();
            return traceId;
        } finally {
            provider.shutdown().join(10, TimeUnit.SECONDS);
        }
    }
}
