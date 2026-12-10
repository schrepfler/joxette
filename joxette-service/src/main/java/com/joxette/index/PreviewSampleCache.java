package com.joxette.index;

import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.QueryCancelledException;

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

    /** How often a caller waiting for another's compare lookup checks whether it was superseded. */
    static final Duration WAIT_SLICE = Duration.ofMillis(100);

    static final class Entry {
        private final String id;
        private final String topic;
        private final String source;
        private final String spec;
        private final PreviewSampler.Sample sample;
        private final PreviewSampleCache owner;
        /** Message bytes plus kept compare results; guarded by the owner. */
        private long bytes;
        private long lastUsed;
        /** Compare (spec 7.8): the stored ids per entity type for this sample, computed at most once per type. */
        private final ConcurrentHashMap<String, CompletableFuture<PreviewCompare.Stored>> stored = new ConcurrentHashMap<>();

        Entry(PreviewSampleCache owner, String id, String topic, String source, String spec, PreviewSampler.Sample sample,
              long bytes, long lastUsed) {
            this.owner = owner;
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
        long bytes() {
            synchronized (owner) {
                return bytes;
            }
        }

        /** The finished comparisons by type. */
        Map<String, PreviewCompare.Stored> stored() {
            Map<String, PreviewCompare.Stored> out = new TreeMap<>();
            stored.forEach((type, f) -> {
                if (f.isDone() && !f.isCompletedExceptionally()) out.put(type, f.join());
            });
            return out;
        }

        /**
         * The stored ids of {@code type}: the kept result, else computed by {@code lookup} on this thread, shared with
         * callers arriving meanwhile, who wait until their own {@code deadline} (then {@code timeout}, not kept) and stop
         * waiting when {@code waiter} is cancelled ({@link QueryCancelledException}). The result is kept (compare runs once
         * per sample, its bytes counted in the cache) unless it is a {@code timeout} whose lookup started with less than
         * {@link PreviewCompare#KEEP_TIMEOUT_FROM} left (an expired deadline included): the next caller retries it. A lookup
         * that throws (cancelled) is forgotten too.
         */
        PreviewCompare.Stored stored(String type, Deadline deadline, CancelToken waiter,
                                     Supplier<PreviewCompare.Stored> lookup) {
            CompletableFuture<PreviewCompare.Stored> mine = new CompletableFuture<>();
            CompletableFuture<PreviewCompare.Stored> existing = stored.putIfAbsent(type, mine);
            if (existing == null) {
                long startedWith = deadline.remainingNanos();
                PreviewCompare.Stored s;
                try {
                    s = lookup.get();
                } catch (Throwable t) {   // Errors too: a waiter must never wait for a future nobody completes
                    mine.completeExceptionally(t);
                    stored.remove(type, mine);
                    throw t;
                }
                mine.complete(s);   // the waiters get it either way
                if (s.status().equals(PreviewCompare.TIMEOUT) && startedWith < PreviewCompare.KEEP_TIMEOUT_FROM.toNanos()) {
                    stored.remove(type, mine);
                } else {
                    owner.grow(this, s.estimatedBytes());
                }
                return s;
            }
            try {
                while (true) {
                    if (waiter.isCancelled()) throw new QueryCancelledException();
                    long remaining = deadline.remainingNanos();
                    if (remaining <= 0) return new PreviewCompare.Stored(PreviewCompare.TIMEOUT, Map.of());
                    try {
                        return existing.get(Math.min(remaining, WAIT_SLICE.toNanos()), TimeUnit.NANOSECONDS);
                    } catch (TimeoutException slice) {
                        // next slice
                    }
                }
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
        Entry entry = new Entry(this, UUID.randomUUID().toString(), topic, source, spec, sample, bytes, clock.millis());
        entries.put(entry.id, entry);
        total += bytes;
        expire();
        evictBeside(entry);
        return entry;
    }

    /**
     * Counts {@code bytes} more for {@code entry} (a kept compare result, spec 7.2: kept within the cache's bytes) while
     * it is still cached, then evicts the least recently used others as {@link #put} does.
     */
    synchronized void grow(Entry entry, long bytes) {
        if (entries.get(entry.id) != entry) return;   // a lookup on an entry already dropped counts nowhere
        entry.bytes += bytes;
        total += bytes;
        evictBeside(entry);
    }

    private void evictBeside(Entry keep) {
        Iterator<Entry> it = entries.values().iterator();
        while (total > maxBytes && it.hasNext()) {
            Entry old = it.next();
            if (old == keep) continue;
            it.remove();
            total -= old.bytes;
        }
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
