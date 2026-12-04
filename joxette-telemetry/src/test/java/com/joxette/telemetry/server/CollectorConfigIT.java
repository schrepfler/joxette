package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import com.joxette.telemetry.server.support.TelemetryClient;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class CollectorConfigIT {

    static final DockerImageName COLLECTOR = DockerImageName.parse("otel/opentelemetry-collector-contrib:0.165.0");
    static final Path CONFIG = Path.of("../deploy/otel-collector/collector.yaml");
    static final String INGEST = "ingest-token-0123456789";
    static final String QUERY = "query-token-0123456789";

    @TempDir Path dir;

    @Test
    void configValidates() {
        try (GenericContainer<?> col = new GenericContainer<>(COLLECTOR)
                .withCopyFileToContainer(MountableFile.forHostPath(CONFIG), "/etc/otelcol/config.yaml")
                .withEnv("TELEMETRY_OTLP_ENDPOINT", "http://telemetry:4318")
                .withEnv("TELEMETRY_INGEST_TOKEN", INGEST)
                .withEnv("OTELCOL_STORAGE_DIR", "/tmp/otelcol")
                .withCommand("validate", "--config=/etc/otelcol/config.yaml")
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(60)))) {
            col.start();   // OneShotStartupCheckStrategy fails the start if the exit code is non-zero
        }
    }

    @Test
    void tracesAndLogsFlowThroughTheCollectorWithSamplingAndFiltering() throws Exception {
        int otlpPort = FreePorts.next();
        int quackPort = FreePorts.next();
        Testcontainers.exposeHostPorts(otlpPort);
        try (TelemetryServer server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                // The Collector reaches the host through Testcontainers' port forwarder, so bind all interfaces.
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST,
                "TELEMETRY_QUERY_TOKEN", QUERY)));
             GenericContainer<?> col = new GenericContainer<>(COLLECTOR)
                     .withCopyFileToContainer(MountableFile.forHostPath(CONFIG), "/etc/otelcol/config.yaml")
                     .withEnv("TELEMETRY_OTLP_ENDPOINT", "http://host.testcontainers.internal:" + otlpPort)
                     .withEnv("TELEMETRY_INGEST_TOKEN", INGEST)
                     .withEnv("OTELCOL_STORAGE_DIR", "/tmp/otelcol")
                     // The image is scratch-based and runs non-root: /tmp does not exist, so mount a writable one.
                     .withTmpFs(Map.of("/tmp/otelcol", "rw,mode=1777"))
                     .withCommand("--config=/etc/otelcol/config.yaml")
                     .withExposedPorts(4318, 13133)
                     .waitingFor(Wait.forHttp("/").forPort(13133).forStatusCode(200))) {
            col.start();
            String collector = "http://" + col.getHost() + ":" + col.getMappedPort(4318);

            Resource resource = Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), "joxette"));
            SdkTracerProvider tracer = SdkTracerProvider.builder().setResource(resource)
                    .addSpanProcessor(SimpleSpanProcessor.create(OtlpHttpSpanExporter.builder()
                            .setEndpoint(collector + "/v1/traces").build()))
                    .build();
            SdkLoggerProvider logs = SdkLoggerProvider.builder().setResource(resource)
                    .addLogRecordProcessor(SimpleLogRecordProcessor.create(OtlpHttpLogRecordExporter.builder()
                            .setEndpoint(collector + "/v1/logs").build()))
                    .build();

            Span maintenance = tracer.get("it").spanBuilder("joxette.compaction")
                    .setAttribute("joxette.maintenance", "true").startSpan();
            String maintenanceTrace = maintenance.getSpanContext().getTraceId();
            maintenance.end();

            Span failed = tracer.get("it").spanBuilder("joxette.write").startSpan();
            failed.setStatus(StatusCode.ERROR);
            String errorTrace = failed.getSpanContext().getTraceId();
            try (Scope ignored = failed.makeCurrent()) {
                logs.get("it").logRecordBuilder().setSeverity(Severity.INFO).setBody("traced-info").emit();
            }
            failed.end();

            logs.get("it").logRecordBuilder().setSeverity(Severity.INFO).setBody("untraced-info").emit();
            logs.get("it").logRecordBuilder().setSeverity(Severity.WARN).setBody("untraced-warn").emit();

            tracer.forceFlush().join(10, TimeUnit.SECONDS);
            logs.forceFlush().join(10, TimeUnit.SECONDS);

            try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, QUERY)) {
                // tail_sampling decision_wait is 10s, then batch + seal (5s).
                await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
                    server.flush();
                    assertThat(client.strings("SELECT trace_id FROM tel.tlake.main.otlp_traces"))
                            .contains(maintenanceTrace, errorTrace);
                    assertThat(client.strings("SELECT body FROM tel.tlake.main.otlp_logs"))
                            .contains("traced-info", "untraced-warn")
                            .doesNotContain("untraced-info");
                });
                assertThat(client.strings("SELECT trace_id FROM tel.tlake.main.otlp_logs WHERE body = 'traced-info'"))
                        .containsExactly(errorTrace);
            } finally {
                tracer.shutdown().join(10, TimeUnit.SECONDS);
                logs.shutdown().join(10, TimeUnit.SECONDS);
            }
        }
    }
}
