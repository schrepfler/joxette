package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TelemetryMainIT {

    @TempDir Path dir;

    @Test
    void startsServesHealthAndMetricsAndRunsHousekeeping() throws Exception {
        int admin = FreePorts.next();
        HttpClient http = HttpClient.newHttpClient();
        try (TelemetryMain.Running running = TelemetryMain.start(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + FreePorts.next(),
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + FreePorts.next(),
                "TELEMETRY_ADMIN_PORT", Integer.toString(admin),
                "TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789",
                "TELEMETRY_QUERY_TOKEN", "query-token-0123456789"))) {

            assertThat(http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + admin + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);

            // The first housekeeping run happens at startup (initial delay 0).
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + admin + "/metrics")).build(),
                            HttpResponse.BodyHandlers.ofString()).body())
                            .contains("telemetry_housekeeping_runs_total{outcome=\"success\"} 1.0"));
        }
    }
}
