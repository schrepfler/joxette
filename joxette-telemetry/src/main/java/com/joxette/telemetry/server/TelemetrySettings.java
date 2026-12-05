package com.joxette.telemetry.server;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Immutable settings for the telemetry process, read from environment variables.
 * Tokens and the S3 secret are never included in {@link #toString()}.
 */
public record TelemetrySettings(
        String catalogPath,
        String dataPath,
        String otlpListen,
        String quackListen,
        int adminPort,
        String ingestToken,
        String queryToken,
        Duration spanRetention,
        Duration metricRetention,
        Duration maintenanceSpanRetention,
        Duration logRetention,
        Duration housekeepingInterval,
        Optional<String> extensionDirectory,
        Optional<S3> s3) {

    static final int MIN_TOKEN_LENGTH = 16;

    public record S3(String endpoint, String accessKey, String secretKey, String region) {
        @Override
        public String toString() {
            return "S3[endpoint=" + endpoint + ", region=" + region + "]";
        }
    }

    public static TelemetrySettings fromEnv(Map<String, String> env) {
        String endpoint = optional(env, "TELEMETRY_S3_ENDPOINT");
        Optional<S3> s3 = Optional.empty();
        if (endpoint != null) {
            String ak = optional(env, "TELEMETRY_S3_ACCESS_KEY");
            String sk = optional(env, "TELEMETRY_S3_SECRET_KEY");
            if (ak == null || sk == null) {
                throw new IllegalArgumentException(
                        "TELEMETRY_S3_ACCESS_KEY and TELEMETRY_S3_SECRET_KEY are required when TELEMETRY_S3_ENDPOINT is set");
            }
            s3 = Optional.of(new S3(endpoint, ak, sk, env.getOrDefault("TELEMETRY_S3_REGION", "us-east-1")));
        }
        return new TelemetrySettings(
                required(env, "TELEMETRY_CATALOG_PATH"),
                required(env, "TELEMETRY_DATA_PATH"),
                env.getOrDefault("TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:4318"),
                env.getOrDefault("TELEMETRY_QUACK_LISTEN", "quack:0.0.0.0:9494"),
                port(env, "TELEMETRY_ADMIN_PORT", 9464),
                token(env, "TELEMETRY_INGEST_TOKEN"),
                token(env, "TELEMETRY_QUERY_TOKEN"),
                days(env, "TELEMETRY_RETENTION_SPANS_DAYS", 30),
                days(env, "TELEMETRY_RETENTION_METRICS_DAYS", 90),
                days(env, "TELEMETRY_RETENTION_MAINTENANCE_DAYS", 365),
                days(env, "TELEMETRY_RETENTION_LOGS_DAYS", 14),
                Duration.ofMinutes(positive(env, "TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES", 60)),
                Optional.ofNullable(optional(env, "TELEMETRY_EXTENSION_DIRECTORY")),
                s3);
    }

    /** True when a listen URI's host is not {@code localhost}, so the listener needs {@code allow_other_hostname}. */
    static boolean needsOtherHostname(String listenUri) {
        String[] parts = listenUri.split(":");
        return parts.length < 2 || !parts[1].equals("localhost");
    }

    private static String required(Map<String, String> env, String key) {
        String v = optional(env, key);
        if (v == null) throw new IllegalArgumentException(key + " is required");
        return v;
    }

    private static String token(Map<String, String> env, String key) {
        String v = required(env, key);
        if (v.length() < MIN_TOKEN_LENGTH) throw new IllegalArgumentException(key + " must be at least 16 characters");
        return v;
    }

    private static String optional(Map<String, String> env, String key) {
        String v = env.get(key);
        return v == null || v.isBlank() ? null : v;
    }

    private static Duration days(Map<String, String> env, String key, int dflt) {
        return Duration.ofDays(positive(env, key, dflt));
    }

    private static long positive(Map<String, String> env, String key, long dflt) {
        String v = optional(env, key);
        if (v == null) return dflt;
        long n;
        try {
            n = Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a positive integer");
        }
        if (n < 1) throw new IllegalArgumentException(key + " must be a positive integer");
        return n;
    }

    private static int port(Map<String, String> env, String key, int dflt) {
        String v = optional(env, key);
        if (v == null) return dflt;
        int n;
        try {
            n = Integer.parseInt(v.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a port between 1 and 65535");
        }
        if (n < 1 || n > 65535) throw new IllegalArgumentException(key + " must be a port between 1 and 65535");
        return n;
    }

    @Override
    public String toString() {
        return "TelemetrySettings[catalogPath=" + catalogPath + ", dataPath=" + dataPath
                + ", otlpListen=" + otlpListen + ", quackListen=" + quackListen + ", adminPort=" + adminPort
                + ", spanRetention=" + spanRetention + ", metricRetention=" + metricRetention
                + ", maintenanceSpanRetention=" + maintenanceSpanRetention + ", logRetention=" + logRetention
                + ", housekeepingInterval=" + housekeepingInterval + ", extensionDirectory=" + extensionDirectory
                + ", s3=" + s3 + "]";
    }
}
