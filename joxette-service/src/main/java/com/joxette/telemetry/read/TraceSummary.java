package com.joxette.telemetry.read;

import java.time.Instant;

/** A root span. {@code runId} is the history-table id of maintenance runs ({@code joxette.run.id}). */
public record TraceSummary(String traceId, String name, String instanceId, String status,
                           Instant startTime, long durationNanos, Long runId) {}
