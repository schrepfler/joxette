package com.joxette.telemetry.read;

import java.time.Instant;

/**
 * One time bucket. {@code value} is null for a bucket with no data (drawn as a gap, never 0).
 * Counters: per-second rate, min/max null. Gauges: avg, min, max. Histograms: mean, min/max null.
 */
public record SeriesBucket(Instant t, Double value, Double min, Double max) {}
