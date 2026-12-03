package com.joxette.telemetry;

import com.joxette.compaction.TriggerSource;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import java.util.Collection;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * One root span per maintenance run (compaction / retention / reconciliation).
 * Span attributes mirror the run's history-table columns one-for-one so sub-project 3
 * can rebuild a history entry from a span. {@code joxette.maintenance=true} is what the
 * Collector's tail sampler keys on to always keep these.
 */
public final class MaintenanceObservation {

    public static final String MAINTENANCE = "joxette.maintenance";
    public static final String RUN_ID = "joxette.run.id";
    public static final String TRIGGER = "trigger";

    private MaintenanceObservation() {}

    public static Observation start(String name, ObservationRegistry registry, long runId, TriggerSource trigger) {
        return Observation.createNotStarted(name, registry)
                .contextualName(name)
                .lowCardinalityKeyValue(TRIGGER, trigger == null ? "unknown" : trigger.getValue())
                .highCardinalityKeyValue(MAINTENANCE, "true")
                .highCardinalityKeyValue(RUN_ID, Long.toString(runId))
                .start();
    }

    /** Null attribute values are skipped; collections are joined with commas. */
    public static void finish(Observation observation, Throwable error, Map<String, Object> attributes) {
        attributes.forEach((key, value) -> {
            if (value != null) {
                observation.highCardinalityKeyValue(key, render(value));
            }
        });
        observation.lowCardinalityKeyValue(PipelineObservations.OUTCOME,
                error == null ? PipelineObservations.COMPLETED : PipelineObservations.FAILED);
        if (error != null) {
            observation.error(error);
        }
        observation.stop();
    }

    private static String render(Object value) {
        if (value instanceof Collection<?> c) {
            return c.stream().map(String::valueOf).collect(Collectors.joining(","));
        }
        return String.valueOf(value);
    }
}
