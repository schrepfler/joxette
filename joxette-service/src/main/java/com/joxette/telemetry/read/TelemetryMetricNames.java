package com.joxette.telemetry.read;

/**
 * Metric names the read side depends on, as exported over OTLP by Micrometer (dotted).
 * If a smoke query shows different names, fix them here only.
 */
public final class TelemetryMetricNames {
    public static final String MESSAGES_WRITTEN = "joxette.messages.written";

    private TelemetryMetricNames() {}
}
