package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.QueryCancelledException;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PreviewSampleCacheTest {

    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-12-10T10:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    static PreviewSampler.Sample sampleOf(int valueBytes) {
        KafkaMessage m = new KafkaMessage("feed", 0, 0, 0, null, new byte[valueBytes], List.of());
        return new PreviewSampler.Sample(List.of(new PreviewSampler.SampledMessage(m, null, null, true)), false, null,
                "general", Instant.EPOCH);
    }

    @Test
    void keysAndHeaderKeysCountTheirUtf8Bytes() {
        KafkaMessage m = new KafkaMessage("feed", 0, 0, 0, "\u00e9\u20ac", new byte[3],
                List.of(new KafkaMessage.Header("\u00fc", new byte[2])));
        PreviewSampleCache cache = new PreviewSampleCache(1000, PreviewSampleCache.TTL, new MutableClock());
        cache.put("feed", "general", "spec", new PreviewSampler.Sample(
                List.of(new PreviewSampler.SampledMessage(m, null, null, true)), false, null, "general", Instant.EPOCH));
        assertThat(cache.totalBytes()).isEqualTo(3 + (2 + 3) + (2 + 2));   // value, key é€, header ü + value
    }

    @Test
    void anEntryLivesFiveMinutesAfterItsLastUse() {
        MutableClock clock = new MutableClock();
        PreviewSampleCache cache = new PreviewSampleCache(1000, PreviewSampleCache.TTL, clock);
        PreviewSampleCache.Entry e = cache.put("feed", "general", "spec", sampleOf(10));
        clock.now = clock.now.plus(Duration.ofMinutes(4));
        assertThat(cache.get(e.id())).isSameAs(e);
        clock.now = clock.now.plus(Duration.ofMinutes(4));   // 4 min after the last use
        assertThat(cache.get(e.id())).isSameAs(e);
        clock.now = clock.now.plus(Duration.ofMinutes(5));
        assertThat(cache.get(e.id())).isNull();
        assertThat(cache.totalBytes()).isZero();
    }

    @Test
    void theLeastRecentlyUsedEntriesGoFirstWhenTheBytesRunOut() {
        PreviewSampleCache cache = new PreviewSampleCache(250, PreviewSampleCache.TTL, new MutableClock());
        PreviewSampleCache.Entry a = cache.put("feed", "general", "a", sampleOf(100));
        PreviewSampleCache.Entry b = cache.put("feed", "general", "b", sampleOf(100));
        cache.get(a.id());   // a is now newer than b
        PreviewSampleCache.Entry c = cache.put("feed", "general", "c", sampleOf(100));
        assertThat(cache.get(b.id())).isNull();
        assertThat(cache.get(a.id())).isSameAs(a);
        assertThat(cache.get(c.id())).isSameAs(c);
        assertThat(cache.totalBytes()).isEqualTo(200);
    }

    @Test
    void anEntryLargerThanTheCapStillServesItsOwnRequest() {
        PreviewSampleCache cache = new PreviewSampleCache(50, PreviewSampleCache.TTL, new MutableClock());
        PreviewSampleCache.Entry big = cache.put("feed", "general", "big", sampleOf(100));
        assertThat(cache.get(big.id())).isSameAs(big);
        cache.put("feed", "general", "next", sampleOf(10));
        assertThat(cache.get(big.id())).isNull();
        assertThat(cache.size()).isEqualTo(1);
    }

    static final PreviewCompare.Stored STORED = new PreviewCompare.Stored(PreviewCompare.OK,
            Map.of(new PreviewSampler.Pos(0, 0), List.of("1")));

    @Test
    void aComparisonRunsOncePerTypeAndCallersArrivingMeanwhileWaitForIt() throws Exception {
        PreviewSampleCache.Entry e = new PreviewSampleCache(1000, PreviewSampleCache.TTL, new MutableClock())
                .put("feed", "general", "spec", sampleOf(1));
        AtomicInteger lookups = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<PreviewCompare.Stored> first = CompletableFuture.supplyAsync(() ->
                e.stored("fixture", Deadline.in(Duration.ofSeconds(5)), () -> {
                    lookups.incrementAndGet();
                    started.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException ie) {
                        throw new IllegalStateException(ie);
                    }
                    return STORED;
                }));
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<PreviewCompare.Stored> second = CompletableFuture.supplyAsync(() ->
                e.stored("fixture", Deadline.in(Duration.ofSeconds(5)), () -> {
                    lookups.incrementAndGet();
                    return new PreviewCompare.Stored(PreviewCompare.OK, Map.of());
                }));
        release.countDown();
        assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(STORED);
        assertThat(second.get(5, TimeUnit.SECONDS)).isEqualTo(STORED);
        assertThat(e.stored("fixture", Deadline.in(Duration.ofSeconds(5)), () -> {
            throw new AssertionError("kept: never looked up again");
        })).isEqualTo(STORED);
        assertThat(lookups).hasValue(1);
        assertThat(e.stored()).containsOnlyKeys("fixture");
    }

    @Test
    void aWaiterPastItsDeadlineGetsATimeoutThatIsNotKept() throws Exception {
        PreviewSampleCache.Entry e = new PreviewSampleCache(1000, PreviewSampleCache.TTL, new MutableClock())
                .put("feed", "general", "spec", sampleOf(1));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<PreviewCompare.Stored> first = CompletableFuture.supplyAsync(() ->
                e.stored("fixture", Deadline.in(Duration.ofSeconds(5)), () -> {
                    started.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException ie) {
                        throw new IllegalStateException(ie);
                    }
                    return STORED;
                }));
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(e.stored("fixture", Deadline.in(Duration.ofMillis(20)), () -> STORED).status())
                .isEqualTo(PreviewCompare.TIMEOUT);
        release.countDown();
        assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(STORED);
        assertThat(e.stored()).containsEntry("fixture", STORED);
    }

    @Test
    void aCancelledLookupIsForgottenSoTheNextCallerLooksUpAgain() {
        PreviewSampleCache.Entry e = new PreviewSampleCache(1000, PreviewSampleCache.TTL, new MutableClock())
                .put("feed", "general", "spec", sampleOf(1));
        assertThatThrownBy(() -> e.stored("fixture", Deadline.in(Duration.ofSeconds(5)), () -> {
            throw new QueryCancelledException();
        })).isInstanceOf(QueryCancelledException.class);
        assertThat(e.stored()).isEmpty();
        assertThat(e.stored("fixture", Deadline.in(Duration.ofSeconds(5)), () -> STORED)).isEqualTo(STORED);
    }

    @Test
    void removingAnEntryReleasesItsBytes() {
        PreviewSampleCache cache = new PreviewSampleCache(1000, PreviewSampleCache.TTL, new MutableClock());
        PreviewSampleCache.Entry e = cache.put("feed", "general", "spec", sampleOf(10));
        cache.remove(e.id());
        assertThat(cache.get(e.id())).isNull();
        assertThat(cache.totalBytes()).isZero();
    }
}
