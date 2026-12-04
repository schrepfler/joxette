package com.joxette.telemetry.server;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/** Self-observation for the telemetry process: Prometheus only, never OTLP into its own receiver. */
public final class TelemetryMetrics {

    private final PrometheusMeterRegistry registry;
    private final Timer duration;
    // Held strongly: Micrometer gauges keep only a weak reference to their state object.
    private final AtomicLong lastSuccessEpochSeconds = new AtomicLong();

    public TelemetryMetrics(PrometheusMeterRegistry registry) {
        this.registry = registry;
        new JvmMemoryMetrics().bindTo(registry);
        new JvmGcMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        this.duration = Timer.builder("telemetry.housekeeping.duration").register(registry);
        Gauge.builder("telemetry.housekeeping.last.success", lastSuccessEpochSeconds, AtomicLong::get)
                .description("Epoch seconds of the last fully successful housekeeping run; 0 before the first")
                .register(registry);
    }

    public void record(HousekeepingResult r) {
        duration.record(r.duration());
        Counter.builder("telemetry.housekeeping.runs").tag("outcome", r.succeeded() ? "success" : "partial")
                .register(registry).increment();
        r.rowsDeleted().forEach((step, rows) ->
                Counter.builder("telemetry.housekeeping.rows.deleted").tag("step", step).register(registry).increment(rows));
        if (r.succeeded()) lastSuccessEpochSeconds.set(Instant.now().getEpochSecond());
    }

    public String scrape() {
        return registry.scrape();
    }
}
