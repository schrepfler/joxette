package com.joxette.telemetry.server;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class AdminHttpServerTest {

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void healthReflectsSupplierAndMetricsServesScrape() throws Exception {
        AtomicBoolean healthy = new AtomicBoolean(true);
        try (AdminHttpServer admin = AdminHttpServer.start(0, healthy::get, () -> "telemetry_up 1\n")) {
            assertThat(get(admin, "/health").statusCode()).isEqualTo(200);
            healthy.set(false);
            HttpResponse<String> down = get(admin, "/health");
            assertThat(down.statusCode()).isEqualTo(503);
            assertThat(down.body()).isEqualTo("{\"status\":\"DOWN\"}");

            HttpResponse<String> metrics = get(admin, "/metrics");
            assertThat(metrics.statusCode()).isEqualTo(200);
            assertThat(metrics.headers().firstValue("Content-Type")).contains("text/plain; version=0.0.4; charset=utf-8");
            assertThat(metrics.body()).isEqualTo("telemetry_up 1\n");

            assertThat(get(admin, "/nope").statusCode()).isEqualTo(404);
        }
    }

    @Test
    void housekeepingMetricsAreExposed() {
        TelemetryMetrics metrics = new TelemetryMetrics(
                new io.micrometer.prometheusmetrics.PrometheusMeterRegistry(io.micrometer.prometheusmetrics.PrometheusConfig.DEFAULT));
        metrics.record(new HousekeepingResult(java.util.Map.of("otlp_traces", 3L), java.util.List.of(), java.time.Duration.ofMillis(5)));
        metrics.record(new HousekeepingResult(java.util.Map.of(), java.util.List.of("expire_snapshots"), java.time.Duration.ofMillis(5)));

        assertThat(metrics.scrape())
                .contains("telemetry_housekeeping_runs_total{outcome=\"success\"} 1.0")
                .contains("telemetry_housekeeping_runs_total{outcome=\"partial\"} 1.0")
                .contains("telemetry_housekeeping_rows_deleted_total{step=\"otlp_traces\"} 3.0")
                .contains("telemetry_housekeeping_last_success")
                .contains("jvm_memory_used_bytes");
    }

    private HttpResponse<String> get(AdminHttpServer admin, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + admin.port() + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
