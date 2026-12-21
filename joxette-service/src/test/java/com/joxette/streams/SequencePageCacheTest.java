package com.joxette.streams;

import com.joxette.replay.EntityRecord;
import com.joxette.streams.SequencePageCache.PageKey;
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

    private static PageKey key(String after, long snapshot) {
        return new PageKey("order", null, null, null, "keys|", snapshot, after);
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

    @ParameterizedTest(name = "{0} records of {1} chars weigh {2}")
    @CsvSource({"0, 0, 0", "1, 0, 200", "3, 100, 900", "2, 50, 500"})
    void weightIsValueLengthsPlus200PerRecord(int records, int valueLength, int weight) {
        assertThat(SequencePageCache.weightOf(page(records, valueLength))).isEqualTo(weight);
    }

    @Test
    void pagesOverTheWeightBoundAreEvicted() {
        SequencePageCache cache = new SequencePageCache(1_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();

        cache.page(key(null, 1), () -> { loads.incrementAndGet(); return page(3, 100); });     // 900
        cache.page(key("e1", 1), () -> { loads.incrementAndGet(); return page(3, 100); });     // 900
        cache.cleanUp();

        assertThat(cache.weightedSize()).isLessThanOrEqualTo(1_000);
        cache.page(key(null, 1), () -> { loads.incrementAndGet(); return page(3, 100); });
        cache.page(key("e1", 1), () -> { loads.incrementAndGet(); return page(3, 100); });
        assertThat(loads.get()).isGreaterThanOrEqualTo(3);   // at least one of the two was loaded again
    }

    @Test
    void aPageIsServedFromTheCacheUntilTenMinutesWithoutAccess() {
        SequencePageCache cache = new SequencePageCache(1_000_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();
        Runnable get = () -> cache.page(key(null, 1), () -> { loads.incrementAndGet(); return page(1, 10); });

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
        SequencePageCache cache = new SequencePageCache(1_000_000, nanos::get);
        AtomicInteger counts = new AtomicInteger();
        TotalKey key = new TotalKey("order", null, null, List.of("a"), 1);

        assertThat(cache.entityTotal(key, () -> { counts.incrementAndGet(); return 42; })).isEqualTo(42);
        advance(Duration.ofMinutes(9));
        assertThat(cache.entityTotal(key, () -> { counts.incrementAndGet(); return 7; })).isEqualTo(42);
        assertThat(cache.entityTotal(new TotalKey("order", null, null, List.of("a"), 2),
                () -> { counts.incrementAndGet(); return 7; })).isEqualTo(7);
        assertThat(counts).hasValue(2);

        advance(Duration.ofMinutes(10).plusSeconds(1));
        assertThat(cache.entityTotal(key, () -> { counts.incrementAndGet(); return 8; })).isEqualTo(8);
        assertThat(counts).hasValue(3);
    }

    @Test
    void aFailedLoadIsNotCached() {
        SequencePageCache cache = new SequencePageCache(1_000_000, nanos::get);
        AtomicInteger loads = new AtomicInteger();
        assertThatThrownBy(() -> cache.page(key(null, 1),
                () -> { loads.incrementAndGet(); throw new IllegalStateException("boom"); }))
                .isInstanceOf(IllegalStateException.class);
        SequencePage p = cache.page(key(null, 1), () -> { loads.incrementAndGet(); return page(1, 1); });
        assertThat(p.sequences()).hasSize(1);
        assertThat(loads).hasValue(2);
    }

    private void advance(Duration d) {
        nanos.addAndGet(d.toNanos());
    }
}
