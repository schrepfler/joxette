package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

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
}
