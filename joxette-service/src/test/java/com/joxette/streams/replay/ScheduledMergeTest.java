package com.joxette.streams.replay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService.SessionStart;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ScheduledMergeTest {

    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    static EntityRecord rec(String id, long off) {
        return new EntityRecord(id, null, "t", 0, off, T0, T0, null, null, null);
    }

    /** offsets (seconds, relative to session start) per entity. */
    static class FakeSource implements SessionSource {
        final List<SessionStart> starts;
        final Map<String, long[]> offsets;
        final AtomicInteger scheduleCalls = new AtomicInteger();
        int pos;

        FakeSource(List<SessionStart> starts, Map<String, long[]> offsets) {
            this.starts = starts;
            this.offsets = offsets;
        }

        public List<SessionStart> next(int limit) {
            int end = Math.min(starts.size(), pos + limit);
            List<SessionStart> r = new ArrayList<>(starts.subList(pos, end));
            pos = end;
            return r;
        }

        public List<ScheduledMessage> schedule(SessionStart s, Duration startOffset) {
            scheduleCalls.incrementAndGet();
            List<ScheduledMessage> out = new ArrayList<>();
            long[] o = offsets.get(s.entityId());
            for (int i = 0; i < o.length; i++) {
                out.add(new ScheduledMessage(rec(s.entityId(), i), startOffset.plusSeconds(o[i])));
            }
            return out;
        }
    }

    static List<String> drain(ScheduledMerge m) {
        List<String> r = new ArrayList<>();
        m.forEachRemaining(x -> r.add(x.record().entityId() + "@" + x.offset().toMillis() / 1000.0));
        return r;
    }

    FakeSource two() {
        return new FakeSource(
                List.of(new SessionStart("e1", T0), new SessionStart("e2", T0.plusSeconds(3))),
                Map.of("e1", new long[] {0, 5, 10}, "e2", new long[] {0, 1}));
    }

    @Test
    void interleavesSessionsByScheduledTime() {
        assertThat(drain(new ScheduledMerge(two(), T0, 1.0, 10)))
                .containsExactly("e1@0.0", "e2@3.0", "e2@4.0", "e1@5.0", "e1@10.0");
    }

    @Test
    void speedScalesSessionStarts() {
        List<String> r = drain(new ScheduledMerge(two(), T0, 2.0, 10));
        assertThat(r).contains("e2@1.5");
    }

    @Test
    void loadsEntitiesOnlyWhenTheirStartIsReached() {
        List<SessionStart> starts = new ArrayList<>();
        Map<String, long[]> offs = new java.util.HashMap<>();
        for (int i = 0; i < 1000; i++) {
            starts.add(new SessionStart("e" + i, T0.plusSeconds(3600L * i)));
            offs.put("e" + i, new long[] {0});
        }
        FakeSource src = new FakeSource(starts, offs);
        ScheduledMerge m = new ScheduledMerge(src, T0, 1.0, 5);
        for (int i = 0; i < 3; i++) {
            m.next();
        }
        assertThat(src.scheduleCalls.get()).isLessThanOrEqualTo(4);
    }

    @Test
    void emitSleepsUntilEachOffset() {
        List<Long> targets = new ArrayList<>();
        List<String> sent = new ArrayList<>();
        ReplayClock clock = new ReplayClock() {
            public long nanoTime() {
                return 1_000L;
            }

            public void sleepUntil(long n) {
                targets.add(n);
            }
        };
        ScheduledMerge.emit(new ScheduledMerge(two(), T0, 1.0, 10), clock, x -> sent.add(x.record().entityId()));
        assertThat(targets).containsExactly(1_000L, 3_000_001_000L, 4_000_001_000L, 5_000_001_000L, 10_000_001_000L);
        assertThat(sent).hasSize(5);
    }

    @Test
    void emptySessionsAreSkipped() {
        FakeSource src = new FakeSource(
                List.of(new SessionStart("a", T0), new SessionStart("b", T0.plusSeconds(1)),
                        new SessionStart("c", T0.plusSeconds(2))),
                Map.of("a", new long[] {}, "b", new long[] {}, "c", new long[] {0}));
        assertThat(drain(new ScheduledMerge(src, T0, 1.0, 1))).containsExactly("c@2.0");
    }

    @Test
    void interruptStopsARunOfEmptySessions() {
        List<SessionStart> starts = new ArrayList<>();
        Map<String, long[]> offs = new java.util.HashMap<>();
        for (int i = 0; i < 1000; i++) {
            starts.add(new SessionStart("e" + i, T0.plusSeconds(i)));
            offs.put("e" + i, new long[] {});
        }
        FakeSource src = new FakeSource(starts, offs) {
            @Override
            public List<ScheduledMessage> schedule(SessionStart s, Duration startOffset) {
                Thread.currentThread().interrupt(); // a cancel arriving while sessions load
                return super.schedule(s, startOffset);
            }
        };
        try {
            assertThat(new ScheduledMerge(src, T0, 1.0, 100).hasNext()).isFalse();
            assertThat(src.scheduleCalls.get()).isEqualTo(1);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void sessionBeforeWindowStartIsClampedToZero() {
        FakeSource src = new FakeSource(List.of(new SessionStart("a", T0.minusSeconds(9))),
                Map.of("a", new long[] {0}));
        assertThat(drain(new ScheduledMerge(src, T0, 1.0, 1))).containsExactly("a@0.0");
    }

    @Test
    void rejectsBadSpeedAndPageSize() {
        assertThatThrownBy(() -> new ScheduledMerge(two(), T0, 0, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScheduledMerge(two(), T0, Double.NaN, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScheduledMerge(two(), T0, 1, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void interruptBetweenDueMessagesStopsEmit() {
        // At high speed every message is already due: sleepUntil returns at once and never
        // sees the interrupt, so the loop itself must check it.
        ReplayClock clock = new ReplayClock() {
            public long nanoTime() {
                return 0;
            }

            public void sleepUntil(long n) {}
        };
        List<String> sent = new ArrayList<>();
        ScheduledMerge.emit(new ScheduledMerge(two(), T0, 1.0, 10), clock, x -> {
            sent.add("x");
            Thread.currentThread().interrupt();
        });
        try {
            assertThat(sent).hasSize(1);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void interruptStopsEmit() {
        ReplayClock clock = new ReplayClock() {
            public long nanoTime() {
                return 0;
            }

            public void sleepUntil(long n) throws InterruptedException {
                throw new InterruptedException();
            }
        };
        List<String> sent = new ArrayList<>();
        ScheduledMerge.emit(new ScheduledMerge(two(), T0, 1.0, 10), clock, x -> sent.add("x"));
        try {
            assertThat(sent).isEmpty();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
