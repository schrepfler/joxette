package com.joxette.reroute;

import java.time.Duration;

/**
 * Adaptive chunk size (spec 11.5 step 6, delta 5.5): chunks start at 2 000 messages and, after each apply, are
 * resized so the next apply takes about half the budget, at most doubling per step, within {@code [1, cap]}.
 */
final class ChunkSizer {

    static final int INITIAL = 2_000;

    private ChunkSizer() {}

    static int initial(int cap) {
        return Math.max(1, Math.min(INITIAL, cap));
    }

    /**
     * @param elapsed how long the apply of {@code current} messages took (zero or less: no measure, so double)
     */
    static int next(int current, Duration elapsed, Duration budget, int cap) {
        long upper = Math.min((long) cap, 2L * current);
        long target;
        if (elapsed.isZero() || elapsed.isNegative()) {
            target = upper;
        } else {
            double scaled = current * (budget.toNanos() / 2.0) / elapsed.toNanos();
            target = Math.min(upper, Math.round(scaled));
        }
        return (int) Math.max(1, Math.min(cap, target));
    }

    /** Half of {@code current}, at least 1. */
    static int halve(int current) {
        return Math.max(1, current / 2);
    }
}
