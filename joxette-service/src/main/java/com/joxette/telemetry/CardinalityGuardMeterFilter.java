package com.joxette.telemetry;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.config.MeterFilterReply;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps per-entity / per-message values out of metric dimensions (OTLP and Prometheus):
 * strips forbidden tag keys, and caps each meter name at {@code maxTagSetsPerMeter}
 * distinct tag sets — new tag sets beyond the cap are denied (the meter becomes a no-op).
 */
public class CardinalityGuardMeterFilter implements MeterFilter {

    static final Set<String> FORBIDDEN_KEYS = Set.of("entity_id", "offset", "kafka_offset", "key");

    private final int maxTagSetsPerMeter;
    private final Map<String, Set<List<Tag>>> seen = new ConcurrentHashMap<>();

    public CardinalityGuardMeterFilter(int maxTagSetsPerMeter) {
        this.maxTagSetsPerMeter = maxTagSetsPerMeter;
    }

    @Override
    public Meter.Id map(Meter.Id id) {
        List<Tag> kept = id.getTags().stream().filter(t -> !FORBIDDEN_KEYS.contains(t.getKey())).toList();
        return kept.size() == id.getTags().size() ? id : id.replaceTags(Tags.of(kept));
    }

    @Override
    public MeterFilterReply accept(Meter.Id id) {
        Set<List<Tag>> tagSets = seen.computeIfAbsent(id.getName(), n -> ConcurrentHashMap.newKeySet());
        List<Tag> tags = id.getTags();
        if (tagSets.contains(tags)) return MeterFilterReply.NEUTRAL;
        synchronized (tagSets) {
            if (tagSets.contains(tags)) return MeterFilterReply.NEUTRAL;
            if (tagSets.size() >= maxTagSetsPerMeter) return MeterFilterReply.DENY;
            tagSets.add(tags);
            return MeterFilterReply.NEUTRAL;
        }
    }
}
