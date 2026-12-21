package com.joxette.streams.replay;

import com.joxette.replay.EntityReplayService.SessionStart;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.joxette.streams.replay.ScheduledMergeTest.T0;
import static org.assertj.core.api.Assertions.assertThat;

/** {@link ReplayClock#withHeartbeat}: long sleeps are sliced so a gone client is noticed while the replay waits. */
class ReplayClockTest {

    /** A clock whose sleeps advance its own time; records every sleep target. */
    static final class FakeClock implements ReplayClock {
        long now;
        final List<Long> sleeps = new ArrayList<>();

        @Override
        public long nanoTime() {
            return now;
        }

        @Override
        public void sleepUntil(long nanos) {
            sleeps.add(nanos);
            now = Math.max(now, nanos);
        }
    }

    private static ScheduledMerge oneSessionAt(long... seconds) {
        return new ScheduledMerge(new ScheduledMergeTest.FakeSource(
                List.of(new SessionStart("e1", T0)), Map.of("e1", seconds)), T0, 1.0, 10);
    }

    @Test
    void sleepsInSlicesAndBeatsBetweenThem() {
        FakeClock base = new FakeClock();
        List<Long> beats = new ArrayList<>();
        ReplayClock clock = ReplayClock.withHeartbeat(base, Duration.ofSeconds(15), () -> beats.add(base.now));
        List<String> sent = new ArrayList<>();

        ScheduledMerge.emit(oneSessionAt(0, 40), clock, m -> sent.add(m.record().entityId()));

        assertThat(sent).hasSize(2);
        long s = 1_000_000_000L;
        assertThat(base.sleeps).containsExactly(15 * s, 30 * s, 40 * s);
        assertThat(beats).containsExactly(15 * s, 30 * s);
    }

    @Test
    void aFailingHeartbeatStopsTheReplay() {
        FakeClock base = new FakeClock();
        ReplayClock clock = ReplayClock.withHeartbeat(base, Duration.ofSeconds(15), () -> {
            throw new UncheckedIOException(new IOException("Broken pipe"));
        });
        List<String> sent = new ArrayList<>();
        try {
            ScheduledMerge.emit(oneSessionAt(0, 40, 41), clock, m -> sent.add(m.record().entityId()));
            assertThat(sent).hasSize(1);
            assertThat(base.sleeps).containsExactly(15_000_000_000L);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
