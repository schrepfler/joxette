package com.joxette.telemetry.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TelemetrySettingsTest {

    private static Map<String, String> minimal() {
        Map<String, String> env = new HashMap<>();
        env.put("TELEMETRY_CATALOG_PATH", "/data/telemetry.ducklake");
        env.put("TELEMETRY_DATA_PATH", "s3://joxette-telemetry/");
        env.put("TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789");
        env.put("TELEMETRY_QUERY_TOKEN", "query-token-0123456789");
        return env;
    }

    @Test
    void defaults() {
        TelemetrySettings s = TelemetrySettings.fromEnv(minimal());

        assertThat(s.catalogPath()).isEqualTo("/data/telemetry.ducklake");
        assertThat(s.dataPath()).isEqualTo("s3://joxette-telemetry/");
        assertThat(s.otlpListen()).isEqualTo("otlp:0.0.0.0:4318");
        assertThat(s.quackListen()).isEqualTo("quack:0.0.0.0:9494");
        assertThat(s.adminPort()).isEqualTo(9464);
        assertThat(s.spanRetention()).isEqualTo(Duration.ofDays(30));
        assertThat(s.metricRetention()).isEqualTo(Duration.ofDays(90));
        assertThat(s.maintenanceSpanRetention()).isEqualTo(Duration.ofDays(365));
        assertThat(s.logRetention()).isEqualTo(Duration.ofDays(14));
        assertThat(s.housekeepingInterval()).isEqualTo(Duration.ofMinutes(60));
        assertThat(s.s3()).isEmpty();
        assertThat(s.extensionDirectory()).isEmpty();
    }

    @Test
    void overrides() {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_OTLP_LISTEN", "otlp:localhost:14318");
        env.put("TELEMETRY_QUACK_LISTEN", "quack:localhost:19494");
        env.put("TELEMETRY_ADMIN_PORT", "19464");
        env.put("TELEMETRY_RETENTION_SPANS_DAYS", "7");
        env.put("TELEMETRY_RETENTION_METRICS_DAYS", "8");
        env.put("TELEMETRY_RETENTION_MAINTENANCE_DAYS", "9");
        env.put("TELEMETRY_RETENTION_LOGS_DAYS", "3");
        env.put("TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES", "5");
        env.put("TELEMETRY_EXTENSION_DIRECTORY", "/tmp/ext");
        env.put("TELEMETRY_S3_ENDPOINT", "http://rustfs:9000");
        env.put("TELEMETRY_S3_ACCESS_KEY", "ak");
        env.put("TELEMETRY_S3_SECRET_KEY", "sk");

        TelemetrySettings s = TelemetrySettings.fromEnv(env);

        assertThat(s.otlpListen()).isEqualTo("otlp:localhost:14318");
        assertThat(s.quackListen()).isEqualTo("quack:localhost:19494");
        assertThat(s.adminPort()).isEqualTo(19464);
        assertThat(s.spanRetention()).isEqualTo(Duration.ofDays(7));
        assertThat(s.metricRetention()).isEqualTo(Duration.ofDays(8));
        assertThat(s.maintenanceSpanRetention()).isEqualTo(Duration.ofDays(9));
        assertThat(s.logRetention()).isEqualTo(Duration.ofDays(3));
        assertThat(s.housekeepingInterval()).isEqualTo(Duration.ofMinutes(5));
        assertThat(s.extensionDirectory()).contains("/tmp/ext");
        assertThat(s.s3()).hasValueSatisfying(s3 -> {
            assertThat(s3.endpoint()).isEqualTo("http://rustfs:9000");
            assertThat(s3.accessKey()).isEqualTo("ak");
            assertThat(s3.secretKey()).isEqualTo("sk");
            assertThat(s3.region()).isEqualTo("us-east-1");
        });
    }

    @ParameterizedTest
    @CsvSource({
            "TELEMETRY_CATALOG_PATH, TELEMETRY_CATALOG_PATH is required",
            "TELEMETRY_DATA_PATH, TELEMETRY_DATA_PATH is required",
            "TELEMETRY_INGEST_TOKEN, TELEMETRY_INGEST_TOKEN is required",
            "TELEMETRY_QUERY_TOKEN, TELEMETRY_QUERY_TOKEN is required",
    })
    void missingRequired(String key, String message) {
        Map<String, String> env = minimal();
        env.remove(key);
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @ParameterizedTest
    @CsvSource({"TELEMETRY_INGEST_TOKEN", "TELEMETRY_QUERY_TOKEN"})
    void tokensMustBeAtLeast16Chars(String key) {
        Map<String, String> env = minimal();
        env.put(key, "too-short");
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(key + " must be at least 16 characters");
    }

    @Test
    void s3EndpointWithoutKeysIsRejected() {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_S3_ENDPOINT", "http://rustfs:9000");
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("TELEMETRY_S3_ACCESS_KEY and TELEMETRY_S3_SECRET_KEY are required when TELEMETRY_S3_ENDPOINT is set");
    }

    @Test
    void toStringHidesSecrets() {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_S3_ENDPOINT", "http://rustfs:9000");
        env.put("TELEMETRY_S3_ACCESS_KEY", "ak");
        env.put("TELEMETRY_S3_SECRET_KEY", "super-secret-key");
        assertThat(TelemetrySettings.fromEnv(env).toString())
                .doesNotContain("ingest-token-0123456789", "query-token-0123456789", "super-secret-key");
    }

    @ParameterizedTest
    @CsvSource({
            "TELEMETRY_RETENTION_SPANS_DAYS, 0",
            "TELEMETRY_RETENTION_SPANS_DAYS, -1",
            "TELEMETRY_RETENTION_SPANS_DAYS, abc",
            "TELEMETRY_RETENTION_METRICS_DAYS, 0",
            "TELEMETRY_RETENTION_METRICS_DAYS, -1",
            "TELEMETRY_RETENTION_METRICS_DAYS, abc",
            "TELEMETRY_RETENTION_MAINTENANCE_DAYS, 0",
            "TELEMETRY_RETENTION_MAINTENANCE_DAYS, -1",
            "TELEMETRY_RETENTION_MAINTENANCE_DAYS, abc",
            "TELEMETRY_RETENTION_LOGS_DAYS, 0",
            "TELEMETRY_RETENTION_LOGS_DAYS, -1",
            "TELEMETRY_RETENTION_LOGS_DAYS, abc",
            "TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES, 0",
            "TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES, -1",
            "TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES, abc",
    })
    void positiveIntegersAreEnforced(String key, String value) {
        Map<String, String> env = minimal();
        env.put(key, value);
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(key + " must be a positive integer");
    }

    @ParameterizedTest
    @CsvSource({"0", "-1", "65536", "abc"})
    void adminPortMustBeInRange(String value) {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_ADMIN_PORT", value);
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("TELEMETRY_ADMIN_PORT must be a port between 1 and 65535");
    }
}
