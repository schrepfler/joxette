package com.joxette.streams;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.EntityRowsRemoved;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.SolScanPartial;
import com.joxette.replay.SolSunburst;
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
 * <p>Page mode also caches each page's {@link SolScanPartial} per program ({@link PartialKey}) and each page's
 * {@link PageLink} (where the next page starts), so a deep cursor request merges the earlier pages' partials without
 * reloading them. Pages, partials and links share the one weight bound and expire and are invalidated alike.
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

    /**
     * One page's scan by one program: {@code programFingerprint} is the bound operations' canonical form plus speed,
     * so whitespace edits that leave the operations alone reuse it.
     */
    public record PartialKey(PageKey page, String programFingerprint) {}

    /** Where the page after a page starts: its last entity id, and whether any entity follows. */
    public record PageLink(String lastEntityId, boolean hasMore) {
        public static PageLink of(SequencePage page) {
            return new PageLink(page.lastEntityId(), page.hasMore());
        }
    }

    /** The cache key of a page's {@link PageLink}. */
    private record LinkKey(PageKey page) {}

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
    /** Per partial: the record and its six lists. */
    static final int PARTIAL_OVERHEAD_BYTES = 200;
    /** Per entity id beyond its chars: the String, its array and the list slot. */
    static final int ID_OVERHEAD_BYTES = 48;
    /** Per slot duration: the record and the list slot. */
    static final int SLOT_BYTES = 32;
    /** Per next-event count beyond its chars. */
    static final int NEXT_OVERHEAD_BYTES = 32;
    /** Per sunburst add beyond its steps: the record and its two lists. */
    static final int ADD_OVERHEAD_BYTES = 48;
    /** Per sunburst step beyond its chars: the record, its boxed element and replayed time, the list slot. */
    static final int STEP_OVERHEAD_BYTES = 64;
    /** Per page link beyond its id's chars. */
    static final int LINK_OVERHEAD_BYTES = 64;

    private final long maxWeight;
    /** Pages ({@link PageKey}), partials ({@link PartialKey}) and links ({@link LinkKey}), under one weight bound. */
    private final Cache<Object, Object> entries;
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
        this.entries = Caffeine.newBuilder()
                .maximumWeight(maxWeight)
                .weigher((Object k, Object v) -> weightOfEntry(v))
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
        if (entries.getIfPresent(key) instanceof SequencePage cached) return cached;
        long generation = generation(key.entityType());
        SequencePage loaded = load.get();
        if (generation(key.entityType()) == generation) {
            entries.put(key, loaded);
            entries.put(new LinkKey(key), PageLink.of(loaded));
        }
        return loaded;
    }

    /** The cached partial for {@code key}, or {@code scan}'s (cached unless it throws or overlapped an invalidation). */
    public SolScanPartial partial(PartialKey key, Supplier<SolScanPartial> scan) {
        if (entries.getIfPresent(key) instanceof SolScanPartial cached) return cached;
        long generation = generation(key.page().entityType());
        SolScanPartial scanned = scan.get();
        if (generation(key.page().entityType()) == generation) entries.put(key, scanned);
        return scanned;
    }

    /** The link of {@code key}'s page, recorded when it was loaded; null when no longer cached. */
    public PageLink link(PageKey key) {
        return entries.getIfPresent(new LinkKey(key)) instanceof PageLink link ? link : null;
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
        entries.asMap().keySet().removeIf(k -> entityTypeOf(k).equals(entityType));
        totals.asMap().keySet().removeIf(k -> k.entityType().equals(entityType));
    }

    @EventListener
    public void onEntityRowsRemoved(EntityRowsRemoved event) {
        invalidate(event.entityType());
    }

    private static String entityTypeOf(Object key) {
        return switch (key) {
            case PageKey p -> p.entityType();
            case PartialKey p -> p.page().entityType();
            case LinkKey l -> l.page().entityType();
            default -> throw new IllegalStateException("unexpected key " + key);
        };
    }

    private static int weightOfEntry(Object value) {
        return switch (value) {
            case SequencePage p -> weightOf(p);
            case SolScanPartial p -> weightOf(p);
            case PageLink l -> LINK_OVERHEAD_BYTES + 2 * len(l.lastEntityId());
            default -> throw new IllegalStateException("unexpected value " + value);
        };
    }

    /**
     * Estimated heap bytes of a partial: {@value #PARTIAL_OVERHEAD_BYTES}, plus 2 bytes per char (UTF-16) of every
     * string, plus {@value #ID_OVERHEAD_BYTES} per entity id, {@value #SLOT_BYTES} per slot duration,
     * {@value #NEXT_OVERHEAD_BYTES} per next-event count, {@value #ADD_OVERHEAD_BYTES} per sunburst add and
     * {@value #STEP_OVERHEAD_BYTES} per sunburst step (pattern elements are shared with the program and not counted).
     */
    static int weightOf(SolScanPartial partial) {
        long bytes = PARTIAL_OVERHEAD_BYTES;
        for (String id : partial.matchedIds()) bytes += ID_OVERHEAD_BYTES + 2L * len(id);
        for (String id : partial.unmatchedIds()) bytes += ID_OVERHEAD_BYTES + 2L * len(id);
        bytes += (long) SLOT_BYTES * partial.slots().size();
        for (SolScanPartial.NextCount n : partial.next()) {
            bytes += NEXT_OVERHEAD_BYTES + 2L * (len(n.event()) + len(n.following()));
        }
        for (SolScanPartial.SunburstAdd a : partial.sunburst()) {
            bytes += ADD_OVERHEAD_BYTES + stepsWeight(a.replayed()) + stepsWeight(a.recorded());
        }
        return (int) Math.min(bytes, Integer.MAX_VALUE);
    }

    private static long stepsWeight(List<SolSunburst.Step> steps) {
        long bytes = 0;
        for (SolSunburst.Step s : steps) {
            bytes += STEP_OVERHEAD_BYTES + 2L * (len(s.name()) + len(s.kind()) + len(s.tag()));
        }
        return bytes;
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
        entries.cleanUp();
        totals.cleanUp();
    }

    long weightedSize() {
        return entries.policy().eviction().orElseThrow().weightedSize().orElseThrow();
    }
}
