package com.joxette.telemetry.read.support;

import com.joxette.telemetry.server.TelemetryServer;
import com.joxette.telemetry.server.TelemetrySettings;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A real joxette-telemetry server (OTLP ingest + Quack) in this JVM, on a local-disk lake,
 * plus OTel SDK providers that export into it. Ports are fixed per instance so the server
 * can be stopped and restarted on the same ports (outage and recovery tests).
 */
public final class TelemetryTestServer implements AutoCloseable {

    public static final String INGEST_TOKEN = "it-ingest-token-0123456789";
    public static final String QUERY_TOKEN = "it-query-token-0123456789";

    private final Path dir;
    private final int otlpPort;
    private final int quackPort;
    private TelemetryServer server;

    private TelemetryTestServer(Path dir, int otlpPort, int quackPort) {
        this.dir = dir;
        this.otlpPort = otlpPort;
        this.quackPort = quackPort;
    }

    public static TelemetryTestServer start(Path dir) throws SQLException {
        TelemetryTestServer t = new TelemetryTestServer(dir, freePort(), freePort());
        t.startServer();
        return t;
    }

    public synchronized void startServer() throws SQLException {
        server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data") + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:0.0.0.0:" + quackPort,
                "TELEMETRY_ADMIN_PORT", String.valueOf(freePort()),
                "TELEMETRY_INGEST_TOKEN", INGEST_TOKEN,
                "TELEMETRY_QUERY_TOKEN", QUERY_TOKEN)));
    }

    public synchronized void stopServer() {
        if (server != null) {
            server.close();
            server = null;
        }
    }

    /** {@code host:port} for {@code joxette.telemetry.query.endpoint}. */
    public String quackEndpoint() {
        return "localhost:" + quackPort;
    }

    /** Seals buffered OTLP data into the lake now. */
    public synchronized void flush() throws SQLException {
        server.flush();
    }

    /** Cumulative meter provider whose periodic reader never fires on its own; call {@link #forceFlush}. */
    public SdkMeterProvider meterProvider(String instanceId) {
        OtlpHttpMetricExporter exporter = OtlpHttpMetricExporter.builder()
                .setEndpoint("http://localhost:" + otlpPort + "/v1/metrics")
                .addHeader("Authorization", "Bearer " + INGEST_TOKEN)
                .build();
        return SdkMeterProvider.builder()
                .setResource(resource(instanceId))
                .registerMetricReader(PeriodicMetricReader.builder(exporter).setInterval(Duration.ofHours(1)).build())
                .build();
    }

    /** Tracer provider exporting each span when it ends. */
    public SdkTracerProvider tracerProvider(String instanceId) {
        OtlpHttpSpanExporter exporter = OtlpHttpSpanExporter.builder()
                .setEndpoint("http://localhost:" + otlpPort + "/v1/traces")
                .addHeader("Authorization", "Bearer " + INGEST_TOKEN)
                .build();
        return SdkTracerProvider.builder()
                .setResource(resource(instanceId))
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
    }

    public static void forceFlush(SdkMeterProvider provider) {
        assertThat(provider.forceFlush().join(10, TimeUnit.SECONDS).isSuccess()).as("metric export accepted").isTrue();
    }

    @Override
    public void close() {
        stopServer();
    }

    private static Resource resource(String instanceId) {
        return Resource.getDefault().merge(Resource.create(Attributes.of(
                AttributeKey.stringKey("service.name"), "joxette",
                AttributeKey.stringKey("service.instance.id"), instanceId)));
    }

    private static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
