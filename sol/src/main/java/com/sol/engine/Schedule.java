package com.sol.engine;

import com.sol.model.Event;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * When each event of a reshaped sequence is replayed. The one scheduling function shared
 * by the editor preview and the replay to Kafka.
 *
 * @param waits   per event, the wait before sending it: its {@code pace} when set, else
 *                {@code dt / speed}
 * @param offsets per event, the time from the start of the replay (cumulative waits)
 * @param total   the last offset, or zero when there are no events
 */
public record Schedule(List<Duration> waits, List<Duration> offsets, Duration total) {

    /**
     * Schedules {@code events} in the given order. {@code dt} is recomputed from {@code ts}
     * ({@code dt[0] = 0}, {@code dt[i] = max(0, ts[i] - ts[i-1])}), so events that never went
     * through the engine are scheduled the same way. A {@code pace} may be a Duration or a
     * number of milliseconds; negative counts as zero; any other value is ignored.
     *
     * @throws IllegalArgumentException when {@code speed} is not finite or not positive
     */
    public static Schedule of(List<Event> events, double speed) {
        if (!Double.isFinite(speed) || speed <= 0)
            throw new IllegalArgumentException("speed must be a positive finite number, got " + speed);
        List<Duration> waits = new ArrayList<>(events.size());
        List<Duration> offsets = new ArrayList<>(events.size());
        Duration offset = Duration.ZERO;
        Instant prev = null;
        for (Event e : events) {
            Duration dt = prev == null || e.ts() == null ? Duration.ZERO : Duration.between(prev, e.ts());
            if (dt.isNegative()) dt = Duration.ZERO;
            if (e.ts() != null) prev = e.ts();
            Duration pace = pace(e.dim(Event.DIM_PACE));
            Duration wait = pace != null ? pace : Duration.ofNanos(Math.round(dt.toNanos() / speed));
            offset = offset.plus(wait);
            waits.add(wait);
            offsets.add(offset);
        }
        return new Schedule(List.copyOf(waits), List.copyOf(offsets), offset);
    }

    private static Duration pace(Object v) {
        Duration d = switch (v) {
            case Duration x -> x;
            case Number n   -> Duration.ofMillis(Math.round(n.doubleValue()));
            case null, default -> null;
        };
        return d == null || !d.isNegative() ? d : Duration.ZERO;
    }
}
