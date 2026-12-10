package com.joxette.index;

import java.time.Clock;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.UUID;

/**
 * Spec 7.2 {@code sampleId}: sampled messages kept in memory on this node for {@link #TTL} after last use, least recently
 * used first out once their message bytes pass {@code maxBytes} (an entry larger than the cap still serves the request
 * that made it). Parse trees are not kept. Bound to its topic and sample source.
 */
final class PreviewSampleCache {

    static final Duration TTL = Duration.ofMinutes(5);

    static final class Entry {
        private final String id;
        private final String topic;
        private final String source;
        private final String spec;
        private final PreviewSampler.Sample sample;
        private final long bytes;
        private long lastUsed;

        Entry(String id, String topic, String source, String spec, PreviewSampler.Sample sample, long bytes, long lastUsed) {
            this.id = id;
            this.topic = topic;
            this.source = source;
            this.spec = spec;
            this.sample = sample;
            this.bytes = bytes;
            this.lastUsed = lastUsed;
        }

        String id() { return id; }
        String topic() { return topic; }
        String source() { return source; }
        String spec() { return spec; }
        PreviewSampler.Sample sample() { return sample; }
        long bytes() { return bytes; }
    }

    private final long maxBytes;
    private final Duration ttl;
    private final Clock clock;
    /** Access order: iteration starts at the least recently used entry. */
    private final LinkedHashMap<String, Entry> entries = new LinkedHashMap<>(16, 0.75f, true);
    private long total;

    PreviewSampleCache(long maxBytes, Duration ttl, Clock clock) {
        this.maxBytes = maxBytes;
        this.ttl = ttl;
        this.clock = clock;
    }

    synchronized Entry put(String topic, String source, String spec, PreviewSampler.Sample sample) {
        long bytes = 0;
        for (PreviewSampler.SampledMessage m : sample.messages()) bytes += m.bytes();
        Entry entry = new Entry(UUID.randomUUID().toString(), topic, source, spec, sample, bytes, clock.millis());
        entries.put(entry.id, entry);
        total += bytes;
        expire();
        Iterator<Entry> it = entries.values().iterator();
        while (total > maxBytes && it.hasNext()) {
            Entry old = it.next();
            if (old == entry) continue;
            it.remove();
            total -= old.bytes;
        }
        return entry;
    }

    /** The entry, touched; null when unknown, expired or evicted. */
    synchronized Entry get(String id) {
        expire();
        Entry e = entries.get(id);
        if (e != null) e.lastUsed = clock.millis();
        return e;
    }

    synchronized int size() {
        return entries.size();
    }

    synchronized long totalBytes() {
        return total;
    }

    private void expire() {
        long now = clock.millis();
        Iterator<Entry> it = entries.values().iterator();
        while (it.hasNext()) {
            Entry e = it.next();
            if (now - e.lastUsed >= ttl.toMillis()) {
                it.remove();
                total -= e.bytes;
            }
        }
    }
}
