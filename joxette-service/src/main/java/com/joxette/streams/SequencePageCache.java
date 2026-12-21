package com.joxette.streams;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.EntityRowsRemoved;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The SOL preview's loaded pages and entity totals, keyed by what decides their contents (type, window, message types,
 * field plan, page start), not by lake snapshot: while recording is live every commit makes a new snapshot, and the
 * preview would never reuse a page. So a cached entry can be stale: it is reused only while younger than
 * {@code joxette.sol.preview-cache-max-age} (default 60 s) from when it was loaded, and data recorded since then is not
 * seen until it expires. Removals are not left to that window: a GDPR entity delete, entity truncate, entity-type
 * delete or entity retention run of this process publishes {@link EntityRowsRemoved}, which drops every entry of the
 * type (another node's removals are only seen once the entries expire). An entry also goes after
 * {@link #EXPIRE_AFTER_ACCESS} without use. Pages are bounded by an estimate of their heap size ({@link #weightOf}) of
 * at most the smaller of {@code joxette.sol.preview-cache-max-bytes} (default 256 MB) and 10 % of the max heap.
 *
 * <p>A load runs outside the cache's locks (two requests for the same missing page may both load it), so a slow load
 * never blocks other keys. A load that overlapped an invalidation of its type is returned but not cached.
 */
@Component
public class SequencePageCache {

    /** One page of {@link StreamSequenceLoader#loadPage}: everything that decides its contents. */
    public record PageKey(String entityType, Instant from, Instant to, List<String> messageTypes, String planKey,
                          String afterEntityId) {
        public PageKey {
            messageTypes = messageTypes == null ? null : List.copyOf(messageTypes);
        }
    }

    /** One {@link StreamSequenceLoader#countEntities}. */
    public record TotalKey(String entityType, Instant from, Instant to, List<String> messageTypes) {
        public TotalKey {
            messageTypes = messageTypes == null ? null : List.copyOf(messageTypes);
        }
    }

    static final Duration EXPIRE_AFTER_ACCESS = Duration.ofMinutes(10);
    /** The bound is at most 1/10 of the max heap. */
    private static final long HEAP_FRACTION_DIVISOR = 10;
    /** Per record: the objects around the strings (record, lists, maps, headers, boxed values). */
    private static final int RECORD_OVERHEAD_BYTES = 300;
    /** A non-string {@code ix_} value (a boxed number or boolean). */
    private static final int BOXED_VALUE_BYTES = 16;
    private static final int MAX_TOTALS = 10_000;

    private final long maxWeight;
    private final Cache<PageKey, SequencePage> pages;
    private final Cache<TotalKey, Long> totals;
    /** Bumped by every invalidation of a type: a load that saw another value started before it and isn't cached. */
    private final Map<String, AtomicLong> generations = new ConcurrentHashMap<>();

    @Autowired
    public SequencePageCache(JoxetteProperties properties) {
        this(properties.getSol().getPreviewCacheMaxAge(), properties.getSol().getPreviewCacheMaxBytes().toBytes(),
                Runtime.getRuntime()::maxMemory, Ticker.systemTicker());
    }

    /** Max age 60 s, no heap limit (tests). */
    public SequencePageCache(long maxWeightBytes, Ticker ticker) {
        this(Duration.ofSeconds(60), maxWeightBytes, ticker);
    }

    /** No heap limit (tests). */
    public SequencePageCache(Duration maxAge, long maxWeightBytes, Ticker ticker) {
        this(maxAge, maxWeightBytes, () -> Long.MAX_VALUE, ticker);
    }

    /**
     * @param maxBytes  the configured bound ({@code joxette.sol.preview-cache-max-bytes})
     * @param maxMemory the JVM's max heap ({@link Runtime#maxMemory()}); the bound is at most a tenth of it
     */
    public SequencePageCache(Duration maxAge, long maxBytes, LongSupplier maxMemory, Ticker ticker) {
        this.maxWeight = Math.min(maxBytes, maxMemory.getAsLong() / HEAP_FRACTION_DIVISOR);
        this.pages = Caffeine.newBuilder()
                .maximumWeight(maxWeight)
                .weigher((PageKey k, SequencePage p) -> weightOf(p))
                .expireAfterWrite(maxAge)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                .ticker(ticker)
                .executor(Runnable::run)
                .build();
        this.totals = Caffeine.newBuilder()
                .maximumSize(MAX_TOTALS)
                .expireAfterWrite(maxAge)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                .ticker(ticker)
                .executor(Runnable::run)
                .build();
    }

    /** The cached page for {@code key}, or {@code load}'s (cached unless it throws or overlapped an invalidation). */
    public SequencePage page(PageKey key, Supplier<SequencePage> load) {
        SequencePage cached = pages.getIfPresent(key);
        if (cached != null) return cached;
        long generation = generation(key.entityType());
        SequencePage loaded = load.get();
        if (generation(key.entityType()) == generation) pages.put(key, loaded);
        return loaded;
    }

    /** The cached total for {@code key}, or {@code count}'s (cached unless it throws or overlapped an invalidation). */
    public long entityTotal(TotalKey key, LongSupplier count) {
        Long cached = totals.getIfPresent(key);
        if (cached != null) return cached;
        long generation = generation(key.entityType());
        long counted = count.getAsLong();
        if (generation(key.entityType()) == generation) totals.put(key, counted);
        return counted;
    }

    /** Drops every page and total of {@code entityType}. */
    public void invalidate(String entityType) {
        generations.computeIfAbsent(entityType, t -> new AtomicLong()).incrementAndGet();
        pages.asMap().keySet().removeIf(k -> k.entityType().equals(entityType));
        totals.asMap().keySet().removeIf(k -> k.entityType().equals(entityType));
    }

    @EventListener
    public void onEntityRowsRemoved(EntityRowsRemoved event) {
        invalidate(event.entityType());
    }

    private long generation(String entityType) {
        AtomicLong g = generations.get(entityType);
        return g == null ? 0 : g.get();
    }

    /**
     * Estimated heap bytes: per record {@value #RECORD_OVERHEAD_BYTES} plus 2 bytes per char (UTF-16) of its value, key,
     * header keys and values, entity id, topic and message type, and of each {@code ix_} dim's name and string value
     * ({@value #BOXED_VALUE_BYTES} for any other value).
     */
    static int weightOf(SequencePage page) {
        long bytes = 0;
        for (LoadedSequence s : page.sequences()) {
            List<EntityRecord> records = s.records();
            for (int i = 0; i < records.size(); i++) {
                EntityRecord r = records.get(i);
                long chars = len(r.value()) + len(r.key()) + len(r.entityId()) + len(r.topic()) + len(r.messageType());
                if (r.headers() != null) {
                    for (CassetteRecord.Header h : r.headers()) chars += len(h.key()) + len(h.value());
                }
                long other = 0;
                if (i < s.ixDims().size()) {
                    for (Map.Entry<String, Object> d : s.ixDims().get(i).entrySet()) {
                        chars += len(d.getKey());
                        if (d.getValue() instanceof String v) chars += v.length();
                        else if (d.getValue() != null) other += BOXED_VALUE_BYTES;
                    }
                }
                bytes += RECORD_OVERHEAD_BYTES + 2 * chars + other;
            }
        }
        return (int) Math.min(bytes, Integer.MAX_VALUE);
    }

    private static int len(String s) {
        return s == null ? 0 : s.length();
    }

    /** The effective bound in estimated bytes. */
    long maxWeight() {
        return maxWeight;
    }

    void cleanUp() {
        pages.cleanUp();
        totals.cleanUp();
    }

    long weightedSize() {
        return pages.policy().eviction().orElseThrow().weightedSize().orElseThrow();
    }
}
