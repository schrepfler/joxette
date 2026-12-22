package com.joxette.streams;

import com.joxette.erasure.EntityRowsRemoved;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.SolScanPartial;
import com.joxette.replay.SolSunburst;
import com.joxette.streams.SequencePageCache.PageKey;
import com.joxette.streams.SequencePageCache.PageLink;
import com.joxette.streams.SequencePageCache.PagePartial;
import com.joxette.streams.SequencePageCache.PartialKey;
import com.joxette.streams.SequencePageCache.TotalKey;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SequencePageCacheTest {

    private final AtomicLong nanos = new AtomicLong();

    private static final Duration HOUR = Duration.ofHours(1);

    private static PageKey key(String after) {
        return key("order", after);
    }

    private static PageKey key(String type, String after) {
        return new PageKey(type, null, null, null, "keys|", after);
    }

    /** A page of one entity with {@code records} records whose values are {@code valueLength} characters long. */
    private static SequencePage page(int records, int valueLength) {
        List<EntityRecord> rs = new ArrayList<>();
        List<Map<String, Object>> ix = new ArrayList<>();
        for (int i = 0; i < records; i++) {
            rs.add(new EntityRecord("e1", "a", "t", 0, i, Instant.EPOCH, Instant.EPOCH, null,
                    valueLength == 0 ? null : "x".repeat(valueLength), null));
            ix.add(Map.of());
        }
        return new SequencePage(List.of(new LoadedSequence("e1", rs, ix)), "e1", false);
    }

    /** Per record: 300 bytes + 2 per char of value, entity id ("e1"), message type ("a") and topic ("t"). */
    @ParameterizedTest(name = "{0} records of {1} chars weigh {2}")
    @CsvSource({"0, 0, 0", "1, 0, 308", "3, 100, 1524", "2, 50, 816"})
    void weightIsAFixedOverheadPlusTwoBytesPerChar(int records, int valueLength, int weight) {
        assertThat(SequencePageCache.weightOf(page(records, valueLength))).isEqualTo(weight);
    }

    @Test
    void keyHeadersAndIxDimsAddToTheWeight() {
        EntityRecord bare = new EntityRecord("e1", "a", "t", 0, 0, Instant.EPOCH, Instant.EPOCH, null, "v", null);
        EntityRecord full = new EntityRecord("e1", "a", "t", 0, 0, Instant.EPOCH, Instant.EPOCH, "key", "v",
                List.of(new com.joxette.replay.CassetteRecord.Header("trace", "abc")));
        int bare1 = SequencePageCache.weightOf(new SequencePage(
                List.of(new LoadedSequence("e1", List.of(bare), List.of(Map.of()))), "e1", false));
        int withKeyAndHeaders = SequencePageCache.weightOf(new SequencePage(
                List.of(new LoadedSequence("e1", List.of(full), List.of(Map.of()))), "e1", false));
        int withIx = SequencePageCache.weightOf(new SequencePage(
                List.of(new LoadedSequence("e1", List.of(full), List.of(Map.of("ix_sport", "football")))), "e1", false));

        assertThat(withKeyAndHeaders).isEqualTo(bare1 + 2 * ("key".length() + "trace".length() + "abc".length()));
        assertThat(withIx).isEqualTo(withKeyAndHeaders + 2 * ("ix_sport".length() + "football".length()));
    }

    /** The bound is the configured size or 10 % of the heap, whichever is smaller. */
    @ParameterizedTest(name = "configured {0}, max heap {1}: {2}")
    @CsvSource({"268435456, 1073741824, 107374182", "268435456, 8589934592, 268435456", "1000, 1000000, 1000"})
    void theBoundIsTheSmallerOfTheConfiguredSizeAndATenthOfTheHeap(long configured, long maxHeap, long bound) {
        assertThat(new SequencePageCache(HOUR, configured, () -> maxHeap, nanos::get).maxWeight()).isEqualTo(bound);
    }

    @Test
    void pagesOverTheWeightBoundAreEvicted() {
        SequencePageCache cache = new SequencePageCache(HOUR, 2_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();

        cache.page(key(null), () -> { loads.incrementAndGet(); return page(3, 100); });     // 1524
        cache.page(key("e1"), () -> { loads.incrementAndGet(); return page(3, 100); });     // 1524
        cache.cleanUp();

        assertThat(cache.weightedSize()).isLessThanOrEqualTo(2_000);
        cache.page(key(null), () -> { loads.incrementAndGet(); return page(3, 100); });
        cache.page(key("e1"), () -> { loads.incrementAndGet(); return page(3, 100); });
        assertThat(loads.get()).isGreaterThanOrEqualTo(3);   // at least one of the two was loaded again
    }

    @Test
    void aPageIsServedFromTheCacheUntilTenMinutesWithoutAccess() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();
        Runnable get = () -> cache.page(key(null), () -> { loads.incrementAndGet(); return page(1, 10); });

        get.run();
        advance(Duration.ofMinutes(9));
        get.run();                                   // an access restarts the 10 min
        advance(Duration.ofMinutes(9));
        get.run();
        assertThat(loads).hasValue(1);

        advance(Duration.ofMinutes(10).plusSeconds(1));
        get.run();
        assertThat(loads).hasValue(2);
    }

    @Test
    void aTotalIsServedFromTheCacheUntilTenMinutesWithoutAccess() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger counts = new AtomicInteger();
        TotalKey key = new TotalKey("order", null, null, List.of("a"));

        assertThat(cache.entityTotal(key, () -> { counts.incrementAndGet(); return 42; })).isEqualTo(42);
        advance(Duration.ofMinutes(9));
        assertThat(cache.entityTotal(key, () -> { counts.incrementAndGet(); return 7; })).isEqualTo(42);
        assertThat(cache.entityTotal(new TotalKey("order", null, null, List.of("b")),
                () -> { counts.incrementAndGet(); return 7; })).isEqualTo(7);
        assertThat(counts).hasValue(2);

        advance(Duration.ofMinutes(10).plusSeconds(1));
        assertThat(cache.entityTotal(key, () -> { counts.incrementAndGet(); return 8; })).isEqualTo(8);
        assertThat(counts).hasValue(3);
    }

    @Test
    void aFailedLoadIsNotCached() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();
        assertThatThrownBy(() -> cache.page(key(null),
                () -> { loads.incrementAndGet(); throw new IllegalStateException("boom"); }))
                .isInstanceOf(IllegalStateException.class);
        SequencePage p = cache.page(key(null), () -> { loads.incrementAndGet(); return page(1, 1); });
        assertThat(p.sequences()).hasSize(1);
        assertThat(loads).hasValue(2);
    }

    @Test
    void aPageIsLoadedAgainOnceOlderThanTheMaxAgeHoweverOftenItIsUsed() {
        SequencePageCache cache = new SequencePageCache(Duration.ofSeconds(60), 1_000_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();
        Runnable get = () -> cache.page(key(null), () -> { loads.incrementAndGet(); return page(1, 10); });

        get.run();
        for (int i = 0; i < 5; i++) {
            advance(Duration.ofSeconds(11));
            get.run();
        }
        assertThat(loads).hasValue(1);                  // 55 s after the load

        advance(Duration.ofSeconds(6));
        get.run();
        assertThat(loads).hasValue(2);
    }

    @Test
    void aTotalIsCountedAgainOnceOlderThanTheMaxAge() {
        SequencePageCache cache = new SequencePageCache(Duration.ofSeconds(60), 1_000_000, nanos::get);
        TotalKey key = new TotalKey("order", null, null, null);

        assertThat(cache.entityTotal(key, () -> 1)).isEqualTo(1);
        advance(Duration.ofSeconds(59));
        assertThat(cache.entityTotal(key, () -> 2)).isEqualTo(1);
        advance(Duration.ofSeconds(2));
        assertThat(cache.entityTotal(key, () -> 3)).isEqualTo(3);
    }

    @Test
    void removedEntityRowsDropOnlyThatTypesPagesAndTotals() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger orderLoads = new AtomicInteger();
        AtomicInteger userLoads = new AtomicInteger();
        AtomicInteger counts = new AtomicInteger();
        Runnable order = () -> cache.page(key("order", null), () -> { orderLoads.incrementAndGet(); return page(1, 1); });
        Runnable user = () -> cache.page(key("user", null), () -> { userLoads.incrementAndGet(); return page(1, 1); });
        Runnable totals = () -> {
            cache.entityTotal(new TotalKey("order", null, null, null), () -> { counts.incrementAndGet(); return 1; });
            cache.entityTotal(new TotalKey("user", null, null, null), () -> { counts.incrementAndGet(); return 1; });
        };
        order.run();
        user.run();
        totals.run();

        cache.onEntityRowsRemoved(new EntityRowsRemoved("order"));
        order.run();
        user.run();
        totals.run();

        assertThat(orderLoads).hasValue(2);
        assertThat(userLoads).hasValue(1);
        assertThat(counts).hasValue(3);                 // only order's total counted again
    }

    @Test
    void aLoadOverlappingAnInvalidationIsNotCached() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();

        cache.page(key(null), () -> {
            loads.incrementAndGet();
            cache.invalidate("order");                  // an erasure commits while the page is being read
            return page(1, 1);
        });
        cache.page(key(null), () -> { loads.incrementAndGet(); return page(1, 1); });

        assertThat(loads).hasValue(2);
    }

    private static SolScanPartial scanPartial(int matchedIds) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < matchedIds; i++) ids.add("e" + i);
        return new SolScanPartial(matchedIds, matchedIds, matchedIds, 0, 0, -1, List.of(), List.of(), List.of(), List.of(), List.of(), ids,
                List.of(), List.of(), 0, 0, false);
    }

    /** A partial of {@code matchedIds} ids with the link of the page it was scanned from. */
    private static PagePartial partial(int matchedIds) {
        return new PagePartial(scanPartial(matchedIds), new PageLink("e9", true));
    }

    /**
     * 200 per partial, 48 + 2 per char per id, 32 per slot duration, 32 + 2 per char per next count, 48 per sunburst
     * add and 64 + 2 per char of name, kind and tag per step.
     */
    @Test
    void aPartialWeighsItsIdsCountsAndSunburstSteps() {
        SolSunburst.Step home = new SolSunburst.Step("home", "tag", 0, "H", 5, 3L);
        SolSunburst.Step end = new SolSunburst.Step("search", "suffix", null, null, 0, null);
        SolScanPartial p = new SolScanPartial(3, 2, 3, 10, 5, 0, List.of(), List.of(),
                List.of(new SolScanPartial.SlotDuration(0, 5)),
                List.of(new SolScanPartial.NextCount(0, "home", "click", 2)),
                List.of(new SolScanPartial.SunburstAdd(List.of(home, end), List.of(home), 10, 5)),
                List.of("e1", "e22"), List.of("e333"), List.of(), 0, 0, false);

        int ids = 3 * 48 + 2 * (2 + 3 + 4);
        int next = 32 + 2 * (4 + 5);
        int steps = 3 * 64 + 2 * ((4 + 3 + 1) + (6 + 6) + (4 + 3 + 1));
        assertThat(SequencePageCache.weightOf(p)).isEqualTo(200 + ids + 32 + next + 48 + steps);
    }

    /** 232 per unit, 80 per field and 2 per char of a field's name and text value. */
    @Test
    void aPartialWeighsItsUnits() {
        Map<String, Object> fields = new java.util.HashMap<>();
        fields.put("plan", "free");
        fields.put("amount", 12L);
        fields.put("gone", null);
        SolScanPartial with = new SolScanPartial(2, 0, 2, 0, 0, -1, List.of(), List.of(), List.of(), List.of(), List.of(),
                List.of(), List.of(), List.of(new SolScanPartial.Unit(fields, true, 1L, 1L),
                        new SolScanPartial.Unit(Map.of(), false, 1L, 1L)), 0, 0, false);

        assertThat(SequencePageCache.weightOf(with) - SequencePageCache.weightOf(scanPartial(0)))
                .isEqualTo(2 * 232 + 3 * 80 + 2 * (4 + 4 + 6 + 4));
    }

    /**
     * A partial outlives the max age: it is dropped only after ten minutes without access (or by an invalidation), so
     * a scroll after a minute of reading doesn't rescan every earlier page.
     */
    @Test
    void aPartialIsKeptWhileReadAndDroppedAfterTenIdleMinutesOrAnInvalidation() {
        SequencePageCache cache = new SequencePageCache(Duration.ofSeconds(60), 1_000_000, nanos::get);
        PartialKey key = new PartialKey(key(null), "ops|1.0");
        AtomicInteger scans = new AtomicInteger();
        Runnable get = () -> cache.partial(key, () -> { scans.incrementAndGet(); return partial(3); });

        get.run();                                      // t0
        advance(Duration.ofSeconds(50));
        get.run();                                      // t50
        advance(Duration.ofSeconds(20));
        get.run();                                      // t70: past the max age
        advance(Duration.ofSeconds(60));
        get.run();                                      // t130
        assertThat(scans).hasValue(1);

        advance(Duration.ofMinutes(10).plusSeconds(1));
        get.run();                                      // ten idle minutes
        assertThat(scans).hasValue(2);

        cache.invalidate("order");
        get.run();
        assertThat(scans).hasValue(3);
    }

    /** A refresh ignores a partial scanned at least the max age ago; the new scan replaces it and counts from now. */
    @Test
    void aRefreshRescansAPartialOlderThanTheMaxAge() {
        SequencePageCache cache = new SequencePageCache(Duration.ofSeconds(60), 1_000_000, nanos::get);
        PartialKey key = new PartialKey(key(null), "p");
        AtomicInteger scans = new AtomicInteger();
        java.util.function.Consumer<Boolean> get =
                refresh -> cache.partial(key, refresh, () -> partial(scans.incrementAndGet()));

        get.accept(true);                               // t0
        advance(Duration.ofSeconds(59));
        get.accept(true);
        assertThat(scans).hasValue(1);
        advance(Duration.ofSeconds(1));
        get.accept(false);                              // t60: only a refresh minds the age
        assertThat(scans).hasValue(1);
        get.accept(true);
        assertThat(scans).hasValue(2);
        advance(Duration.ofSeconds(59));
        get.accept(true);                               // reading doesn't renew it, scanning did
        assertThat(scans).hasValue(2);
        assertThat(cache.partial(key, () -> { throw new AssertionError("rescanned"); }).partial().scanned()).isEqualTo(2);
    }

    @Test
    void partialsAreKeyedByProgram() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger scans = new AtomicInteger();

        cache.partial(new PartialKey(key(null), "a|1.0"), () -> { scans.incrementAndGet(); return partial(1); });
        cache.partial(new PartialKey(key(null), "b|1.0"), () -> { scans.incrementAndGet(); return partial(1); });
        cache.partial(new PartialKey(key(null), "a|1.0"), () -> { scans.incrementAndGet(); return partial(1); });

        assertThat(scans).hasValue(2);
    }

    @Test
    void removedEntityRowsDropThatTypesPartialsAndLinks() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        AtomicInteger orderScans = new AtomicInteger();
        AtomicInteger userScans = new AtomicInteger();
        Runnable order = () -> cache.partial(new PartialKey(key("order", null), "p"),
                () -> { orderScans.incrementAndGet(); return partial(1); });
        Runnable user = () -> cache.partial(new PartialKey(key("user", null), "p"),
                () -> { userScans.incrementAndGet(); return partial(1); });
        order.run();
        user.run();

        cache.onEntityRowsRemoved(new EntityRowsRemoved("order"));
        order.run();
        user.run();

        assertThat(orderScans).hasValue(2);
        assertThat(userScans).hasValue(1);
    }

    @Test
    void aScanOverlappingAnInvalidationIsNotCached() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        PartialKey key = new PartialKey(key(null), "p");
        AtomicInteger scans = new AtomicInteger();

        cache.partial(key, () -> {
            scans.incrementAndGet();
            cache.invalidate("order");
            return partial(1);
        });
        cache.partial(key, () -> { scans.incrementAndGet(); return partial(1); });

        assertThat(scans).hasValue(2);
    }

    @Test
    void pagesAndPartialsShareOneWeightBound() {
        SequencePageCache cache = new SequencePageCache(HOUR, 1_000_000, nanos::get);
        cache.page(key(null), () -> page(1, 10));
        cache.partial(new PartialKey(key(null), "p"), () -> partial(2));
        cache.cleanUp();

        long link = SequencePageCache.LINK_OVERHEAD_BYTES + 2 * 2;
        assertThat(cache.weightedSize())
                .isEqualTo(SequencePageCache.weightOf(page(1, 10)) + SequencePageCache.weightOf(scanPartial(2)) + link);
    }

    /** A partial keeps the link of the load it was scanned from, even once that page has expired and been reloaded. */
    @Test
    void aPartialKeepsTheLinkOfThePageItWasScannedFrom() {
        SequencePageCache cache = new SequencePageCache(Duration.ofSeconds(60), 1_000_000, nanos::get);
        PartialKey key = new PartialKey(key(null), "p");
        cache.page(key(null), () -> page(1, 1));
        advance(Duration.ofSeconds(50));
        cache.partial(key, () -> new PagePartial(scanPartial(1), new PageLink("e1", true)));
        advance(Duration.ofSeconds(20));                // the page has expired, the partial has not

        cache.page(key(null), () -> new SequencePage(List.of(), "e0", true));

        assertThat(cache.partial(key, () -> { throw new AssertionError("rescanned"); }).link())
                .isEqualTo(new PageLink("e1", true));
    }

    private void advance(Duration d) {
        nanos.addAndGet(d.toNanos());
    }
}
