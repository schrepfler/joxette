package com.joxette.recording;

import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Counts, per topic and routing generation, the batches that were routed but are not finished yet: a batch enters right
 * after {@code router.snapshot()} and exits once its write and its {@code known_entities} upsert are done (or it was
 * dropped or failed). A re-route job waits on {@link #noneOlderThan} so no batch routed under older rules can still
 * write after it rewrote history.
 */
@Component
public class InFlightBatches {

    private final ConcurrentHashMap<String, ConcurrentHashMap<Long, LongAdder>> counts = new ConcurrentHashMap<>();

    public void enter(String topic, long generation) {
        counts.computeIfAbsent(topic, t -> new ConcurrentHashMap<>())
                .computeIfAbsent(generation, g -> new LongAdder())
                .increment();
    }

    public void exit(String topic, long generation) {
        // compute() on the topic map is atomic per key, so a racing enter cannot be lost with a removed entry.
        counts.computeIfPresent(topic, (t, byGen) -> {
            byGen.computeIfPresent(generation, (g, adder) -> {
                adder.decrement();
                return adder.sum() <= 0 ? null : adder;
            });
            return byGen.isEmpty() ? null : byGen;
        });
    }

    /** True when every in-flight batch of {@code topic} was routed at {@code generation} or later. */
    public boolean noneOlderThan(String topic, long generation) {
        var byGen = counts.get(topic);
        if (byGen == null) return true;
        for (var e : byGen.entrySet()) {
            if (e.getKey() < generation && e.getValue().sum() > 0) return false;
        }
        return true;
    }

    /** In-flight batches of {@code topic} routed at exactly {@code generation}. */
    public long count(String topic, long generation) {
        var byGen = counts.get(topic);
        if (byGen == null) return 0;
        var adder = byGen.get(generation);
        return adder == null ? 0 : adder.sum();
    }
}
