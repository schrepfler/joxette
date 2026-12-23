package com.joxette.streams;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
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
 * <p>Page mode also caches each page's {@link SolScanPartial} per program ({@link PartialKey}) together with the
 * {@link PageLink} of the very page load it was scanned from ({@link PagePartial}), so a deep cursor request merges the
 * earlier pages' partials without reloading them, and the next page always starts where the partial's page ended even
 * once that page has expired and been reloaded with other boundaries. Pages and partials share the one weight bound and
 * are invalidated alike, but a partial has no max age: it goes only after {@link #EXPIRE_AFTER_ACCESS} without use (or
 * by eviction or invalidation), so a scroll after a minute of reading doesn't rescan every earlier page. Its totals can
 * then lag data recorded since its scan for as long as the preview keeps reading it. A caller that wants newer ones asks
 * with {@code refresh}, which scans again what was scanned at least the max age ago (from a cached page if that is
 * younger than the max age, so the data is at most twice that old).
 *
 * <p>A load runs outside the cache's locks (two requests for the same missing page may both load it), so a slow load
 * never blocks other keys. A load that overlapped an invalidation of its type is returned but not cached.
 */
@Component
public class SequencePageCache {

    /** One page of {@link StreamSequenceLoader#loadPage}: everything that decides its contents. */
    public record PageKey(String entityType, Instant from, Instant to, List<String> messageTypes, String planKey,
                          String afterEntityId, Integer sample) {
        public PageKey {
            messageTypes = messageTypes == null ? null : List.copyOf(messageTypes);
        }

        public PageKey(String entityType, Instant from, Instant to, List<String> messageTypes, String planKey,
                       String afterEntityId) {
            this(entityType, from, to, messageTypes, planKey, afterEntityId, null);
        }
    }

    /**
     * One page's scan by one program: {@code programFingerprint} is the SHA-256 (hex) of the query text, its bound
     * parameters (sorted by name, each value with its type) and the speed, so any edit of the text scans anew.
     */
    public record PartialKey(PageKey page, String programFingerprint) {}

    /** Where the page after a page starts: its last entity id, and whether any entity follows. */
    public record PageLink(String lastEntityId, boolean hasMore) {
        public static PageLink of(SequencePage page) {
            return new PageLink(page.lastEntityId(), page.hasMore());
        }
    }

    /** A page's partial for one program and the link of the page load it was scanned from. */
    public record PagePartial(SolScanPartial partial, PageLink link) {}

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
    /** Per partial: the record and its eight lists. */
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
    /** Per unit beyond its fields: the record, its two boxed times, its map and table, the list slot. */
    static final int UNIT_OVERHEAD_BYTES = 232;
    /** Per field of a unit beyond its name's and text value's chars: the map entry and the value object. */
    static final int FIELD_OVERHEAD_BYTES = 80;
    /** Per page link beyond its id's chars, with the entry that holds it and its partial. */
    static final int LINK_OVERHEAD_BYTES = 64;

    private final long maxWeight;
    private final Ticker ticker;
    private final long maxAgeNanos;
    /**
     * Pages ({@link PageKey} → {@link TimedPage}) and partials ({@link PartialKey} → {@link TimedPartial}), under one
     * weight bound; {@link EntryExpiry} gives each kind its own expiry.
     */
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
        this.ticker = ticker;
        this.maxAgeNanos = maxAge.toNanos();
        this.entries = Caffeine.newBuilder()
                .maximumWeight(maxWeight)
                .weigher((Object k, Object v) -> weightOfEntry(v))
                .expireAfter(new EntryExpiry(maxAgeNanos, EXPIRE_AFTER_ACCESS.toNanos()))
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
        if (entries.getIfPresent(key) instanceof TimedPage cached) return cached.page();
        long generation = generation(key.entityType());
        SequencePage loaded = load.get();
        if (generation(key.entityType()) == generation) entries.put(key, new TimedPage(loaded, ticker.read()));
        return loaded;
    }

    /** The cached partial for {@code key}, or {@code scan}'s (cached unless it throws or overlapped an invalidation). */
    public PagePartial partial(PartialKey key, Supplier<PagePartial> scan) {
        return partial(key, false, scan);
    }

    /** {@link #partial(PartialKey, Supplier)}; {@code refresh} replaces a partial scanned at least the max age ago. */
    public PagePartial partial(PartialKey key, boolean refresh, Supplier<PagePartial> scan) {
        if (entries.getIfPresent(key) instanceof TimedPartial cached
                && !(refresh && ticker.read() - cached.scannedAt() >= maxAgeNanos)) return cached.partial();
        long generation = generation(key.page().entityType());
        PagePartial scanned = scan.get();
        if (generation(key.page().entityType()) == generation) {
            entries.put(key, new TimedPartial(scanned, ticker.read()));
        }
        return scanned;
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

    /** A cached page and when it was loaded (ticker nanos), which its max age counts from. */
    private record TimedPage(SequencePage page, long loadedAt) {}

    /** A cached partial and when its scan ended (ticker nanos), which only a refresh looks at. */
    private record TimedPartial(PagePartial partial, long scannedAt) {}

    /**
     * A page expires {@code maxAge} after its load or {@code idle} after its last access, whichever comes first. A
     * partial only expires {@code idle} after its last access: it is a scan of a page by one program, cheap to keep and
     * costly to redo (a deep cursor request merges every earlier page's partial), and it keeps the link of the page it
     * was scanned from, so it stays consistent on its own; removals reach it through {@link #invalidate}.
     */
    private record EntryExpiry(long maxAgeNanos, long idleNanos) implements Expiry<Object, Object> {
        @Override
        public long expireAfterCreate(Object key, Object value, long currentTime) {
            return remaining(value, currentTime);
        }

        @Override
        public long expireAfterUpdate(Object key, Object value, long currentTime, long currentDuration) {
            return remaining(value, currentTime);
        }

        @Override
        public long expireAfterRead(Object key, Object value, long currentTime, long currentDuration) {
            return remaining(value, currentTime);
        }

        private long remaining(Object value, long now) {
            if (value instanceof TimedPage p) {
                return Math.max(0, Math.min(p.loadedAt() + maxAgeNanos - now, idleNanos));
            }
            return idleNanos;
        }
    }

    private static String entityTypeOf(Object key) {
        return switch (key) {
            case PageKey p -> p.entityType();
            case PartialKey p -> p.page().entityType();
            default -> throw new IllegalStateException("unexpected key " + key);
        };
    }

    private static int weightOfEntry(Object value) {
        return switch (value) {
            case TimedPage p -> weightOf(p.page());
            case TimedPartial p -> weightOf(p.partial().partial()) + LINK_OVERHEAD_BYTES
                    + 2 * len(p.partial().link().lastEntityId());
            default -> throw new IllegalStateException("unexpected value " + value);
        };
    }

    /**
     * Estimated heap bytes of a partial: {@value #PARTIAL_OVERHEAD_BYTES}, plus 2 bytes per char (UTF-16) of every
     * string, plus {@value #ID_OVERHEAD_BYTES} per entity id, {@value #SLOT_BYTES} per slot duration,
     * {@value #NEXT_OVERHEAD_BYTES} per next-event count, {@value #ADD_OVERHEAD_BYTES} per sunburst add,
     * {@value #STEP_OVERHEAD_BYTES} per sunburst step, {@value #UNIT_OVERHEAD_BYTES} per unit and
     * {@value #FIELD_OVERHEAD_BYTES} per field of a unit (pattern elements are shared with the program and not counted).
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
        for (SolScanPartial.Unit u : partial.units()) {
            bytes += UNIT_OVERHEAD_BYTES;
            for (Map.Entry<String, Object> f : u.fields().entrySet()) {
                bytes += FIELD_OVERHEAD_BYTES
                        + 2L * (len(f.getKey()) + (f.getValue() instanceof String text ? text.length() : 0));
            }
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
