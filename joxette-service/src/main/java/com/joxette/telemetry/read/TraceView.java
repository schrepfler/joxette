package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;

/** A whole trace for the waterfall view. {@code truncated} when it had more than 10,000 spans. */
public record TraceView(String traceId, Instant startTime, long durationNanos, int spanCount,
                        boolean truncated, List<SpanNode> roots) {}
