package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** {@code kind} and {@code unit} are null when the metric has no points in the window. */
public record MetricSeries(String name, Map<String, String> tags, MetricKind kind, String unit,
                           long stepSeconds, Instant from, Instant to, List<SeriesBucket> buckets) {}
