package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** One span in a trace tree. {@code startOffsetNanos} is relative to the trace start. */
public record SpanNode(String spanId, String parentSpanId, String name, String instanceId, String kind,
                       String status, String statusMessage, Instant startTime, long startOffsetNanos,
                       long durationNanos, Map<String, Object> attributes, List<Map<String, Object>> events,
                       List<SpanNode> children) {}
