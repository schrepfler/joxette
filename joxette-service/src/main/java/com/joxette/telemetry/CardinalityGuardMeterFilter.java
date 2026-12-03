package com.joxette.telemetry;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.config.MeterFilterReply;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps per-entity / per-message values out of metric dimensions (OTLP and Prometheus):
 * strips forbidden tag keys, and caps each meter name at {@code maxTagSetsPerMeter}
 * distinct tag sets — new tag sets beyond the cap are denied (the meter becomes a no-op) and a
 * WARN is logged once per meter name.
 *
 * <p>The alert meters in {@link #CAP_EXEMPT_METER_NAMES} are tagged per topic (and partition) and
 * back Prometheus alerts, so they are exempt from the cap: losing a series there would silently
 * blind an alert. Forbidden tag keys are still stripped from them.
 */
public class CardinalityGuardMeterFilter implements MeterFilter {

    private static final Logger log = LoggerFactory.getLogger(CardinalityGuardMeterFilter.class);

    static final Set<String> FORBIDDEN_KEYS = Set.of("entity_id", "offset", "kafka_offset", "key");

    /** Micrometer names behind {@code joxette_consumer_lag}, {@code joxette_write_channel_depth}, {@code joxette_sink_state}. */
    static final Set<String> CAP_EXEMPT_METER_NAMES =
            Set.of("joxette.consumer.lag", "joxette.write.channel.depth", "joxette.sink.state");

    private final int maxTagSetsPerMeter;
    // Never pruned: tag sets of meters that were removed (e.g. a topic that stopped being
    // recorded) still count toward the cap, so heavy topic churn can exhaust it.
    private final Map<String, Set<List<Tag>>> seen = new ConcurrentHashMap<>();
    private final Set<String> warnedMeterNames = ConcurrentHashMap.newKeySet();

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
        if (CAP_EXEMPT_METER_NAMES.contains(id.getName())) return MeterFilterReply.NEUTRAL;
        Set<List<Tag>> tagSets = seen.computeIfAbsent(id.getName(), n -> ConcurrentHashMap.newKeySet());
        List<Tag> tags = id.getTags();
        if (tagSets.contains(tags)) return MeterFilterReply.NEUTRAL;
        synchronized (tagSets) {
            if (tagSets.contains(tags)) return MeterFilterReply.NEUTRAL;
            if (tagSets.size() >= maxTagSetsPerMeter) {
                if (warnedMeterNames.add(id.getName())) {
                    log.warn("Meter '{}' reached the cardinality cap of {} tag sets; further tag sets are dropped "
                            + "(logged once per meter)", id.getName(), maxTagSetsPerMeter);
                }
                return MeterFilterReply.DENY;
            }
            tagSets.add(tags);
            return MeterFilterReply.NEUTRAL;
        }
    }
}
