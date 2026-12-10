package com.joxette.index;

import com.joxette.timeline.Deadline;

import java.time.Clock;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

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
        /** Compare (spec 7.8): the stored ids per entity type for this sample, computed at most once per type. */
        private final ConcurrentHashMap<String, CompletableFuture<PreviewCompare.Stored>> stored = new ConcurrentHashMap<>();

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

        /** The finished comparisons by type. */
        Map<String, PreviewCompare.Stored> stored() {
            Map<String, PreviewCompare.Stored> out = new TreeMap<>();
            stored.forEach((type, f) -> {
                if (f.isDone() && !f.isCompletedExceptionally()) out.put(type, f.join());
            });
            return out;
        }

        /**
         * The stored ids of {@code type}: the kept result, else computed by {@code lookup} on this thread and kept
         * (whatever its status: compare runs once per sample), shared with callers arriving meanwhile, who wait until their
         * own {@code deadline} (then {@code timeout}, not kept). A lookup that throws (cancelled) is forgotten, so a later
         * caller computes it again.
         */
        PreviewCompare.Stored stored(String type, Deadline deadline, Supplier<PreviewCompare.Stored> lookup) {
            CompletableFuture<PreviewCompare.Stored> mine = new CompletableFuture<>();
            CompletableFuture<PreviewCompare.Stored> existing = stored.putIfAbsent(type, mine);
            if (existing == null) {
                try {
                    PreviewCompare.Stored s = lookup.get();
                    mine.complete(s);
                    return s;
                } catch (Throwable t) {   // Errors too: a waiter must never wait for a future nobody completes
                    stored.remove(type, mine);
                    mine.completeExceptionally(t);
                    throw t;
                }
            }
            try {
                return existing.get(Math.max(0, deadline.remainingNanos()), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                return new PreviewCompare.Stored(PreviewCompare.TIMEOUT, Map.of());
            } catch (ExecutionException e) {
                return new PreviewCompare.Stored(PreviewCompare.UNAVAILABLE, Map.of());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new PreviewCompare.Stored(PreviewCompare.UNAVAILABLE, Map.of());
            }
        }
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

    /** Drops the entry (a sampling cancelled after it was cached). */
    synchronized void remove(String id) {
        Entry e = entries.remove(id);
        if (e != null) total -= e.bytes;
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
