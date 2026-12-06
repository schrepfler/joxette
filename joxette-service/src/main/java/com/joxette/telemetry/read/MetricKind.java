package com.joxette.telemetry.read;

/** How a metric is aggregated per bucket. A non-monotonic sum is reported as GAUGE. */
public enum MetricKind { COUNTER, GAUGE, HISTOGRAM }
