package com.joxette.streams;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.replay.EntityRecord;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The SOL preview's loaded pages and entity totals, keyed by the lake snapshot they were read at: any commit makes a
 * new snapshot, so a cached page is never stale, only unused. Bounded by an estimate of the pages' size (sum of value
 * lengths + 200 bytes per record, at most {@link #MAX_WEIGHT_BYTES}); entries expire 10 minutes after their last use.
 *
 * <p>A load runs outside the cache's locks (two requests for the same missing page may both load it), so a slow load
 * never blocks other keys.
 */
@Component
public class SequencePageCache {

    /** One page of {@link StreamSequenceLoader#loadPage}: everything that decides its contents. */
    public record PageKey(String entityType, Instant from, Instant to, List<String> messageTypes, String planKey,
                          long snapshotId, String afterEntityId) {
        public PageKey {
            messageTypes = messageTypes == null ? null : List.copyOf(messageTypes);
        }
    }

    /** One {@link StreamSequenceLoader#countEntities}. */
    public record TotalKey(String entityType, Instant from, Instant to, List<String> messageTypes, long snapshotId) {
        public TotalKey {
            messageTypes = messageTypes == null ? null : List.copyOf(messageTypes);
        }
    }

    static final long MAX_WEIGHT_BYTES = 256L << 20;
    static final Duration EXPIRE_AFTER_ACCESS = Duration.ofMinutes(10);
    private static final int RECORD_OVERHEAD_BYTES = 200;
    private static final int MAX_TOTALS = 10_000;

    private final Cache<PageKey, SequencePage> pages;
    private final Cache<TotalKey, Long> totals;

    @Autowired
    public SequencePageCache() {
        this(MAX_WEIGHT_BYTES, Ticker.systemTicker());
    }

    public SequencePageCache(long maxWeightBytes, Ticker ticker) {
        this.pages = Caffeine.newBuilder()
                .maximumWeight(maxWeightBytes)
                .weigher((PageKey k, SequencePage p) -> weightOf(p))
                .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                .ticker(ticker)
                .executor(Runnable::run)
                .build();
        this.totals = Caffeine.newBuilder()
                .maximumSize(MAX_TOTALS)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                .ticker(ticker)
                .executor(Runnable::run)
                .build();
    }

    /** The cached page for {@code key}, or {@code load}'s (cached unless it throws). */
    public SequencePage page(PageKey key, Supplier<SequencePage> load) {
        SequencePage cached = pages.getIfPresent(key);
        if (cached != null) return cached;
        SequencePage loaded = load.get();
        pages.put(key, loaded);
        return loaded;
    }

    /** The cached total for {@code key}, or {@code count}'s (cached unless it throws). */
    public long entityTotal(TotalKey key, LongSupplier count) {
        Long cached = totals.getIfPresent(key);
        if (cached != null) return cached;
        long counted = count.getAsLong();
        totals.put(key, counted);
        return counted;
    }

    /** Estimated bytes: the value lengths plus {@value #RECORD_OVERHEAD_BYTES} per record. */
    static int weightOf(SequencePage page) {
        long bytes = 0;
        for (LoadedSequence s : page.sequences()) {
            for (EntityRecord r : s.records()) {
                bytes += RECORD_OVERHEAD_BYTES + (r.value() == null ? 0 : r.value().length());
            }
        }
        return (int) Math.min(bytes, Integer.MAX_VALUE);
    }

    void cleanUp() {
        pages.cleanUp();
        totals.cleanUp();
    }

    long weightedSize() {
        return pages.policy().eviction().orElseThrow().weightedSize().orElseThrow();
    }
}
