package com.joxette.config;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Logs a WARN at startup for configuration keys that are still accepted but do nothing.
 *
 * <ul>
 *   <li>{@code joxette.inline.threshold-mb} / {@code joxette.inline.threshold-records}: never
 *       wired to DuckLake. The inlining limit is {@code joxette.catalog.inlining-row-limit};
 *       flushing of inlined rows is {@code joxette.compaction.threshold.inlined-flush-rows}
 *       plus the daily compaction run.</li>
 * </ul>
 *
 * <p>Uses Spring's relaxed binding, so {@code JOXETTE_INLINE_THRESHOLDRECORDS}-style environment
 * variables are caught as well.
 */
@Component
public class DeprecatedConfigWarner {

    private static final Logger log = LoggerFactory.getLogger(DeprecatedConfigWarner.class);

    private final Environment environment;

    public DeprecatedConfigWarner(Environment environment) {
        this.environment = environment;
    }

    @PostConstruct
    void warnOnStartup() {
        for (String key : deprecatedKeysSet()) {
            log.warn("Configuration key '{}' is deprecated and has no effect: DuckLake data inlining is "
                    + "set by 'joxette.catalog.inlining-row-limit' and inlined rows are flushed by "
                    + "'joxette.compaction.threshold.inlined-flush-rows' (and the daily compaction run). "
                    + "Remove the key.", key);
        }
    }

    /** The deprecated keys present in the environment, as {@code joxette.inline.<name>}. */
    public List<String> deprecatedKeysSet() {
        List<String> keys = new ArrayList<>();
        Map<String, Object> inline = Binder.get(environment)
                .bind("joxette.inline", Bindable.mapOf(String.class, Object.class))
                .orElse(Map.of());
        for (String name : inline.keySet()) {
            // Relaxed forms (thresholdRecords, THRESHOLDRECORDS from an env var) -> canonical name.
            String canonical = switch (name.replace("-", "").replace("_", "").toLowerCase(java.util.Locale.ROOT)) {
                case "thresholdmb" -> "threshold-mb";
                case "thresholdrecords" -> "threshold-records";
                default -> name;
            };
            String key = "joxette.inline." + canonical;
            if (!keys.contains(key)) keys.add(key);
        }
        keys.sort(null);
        return keys;
    }
}
