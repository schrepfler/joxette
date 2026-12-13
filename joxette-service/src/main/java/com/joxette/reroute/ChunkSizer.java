package com.joxette.reroute;

import java.time.Duration;

/**
 * Adaptive chunk size (spec 11.5 step 6, delta 5.5): chunks start at 2 000 messages and, after each apply, are
 * resized so the next apply takes about half the budget left after the fixed per-apply cost (never more than the
 * proportional fit to that time), at most doubling per step, within {@code [1, cap]}. Apply time is modelled as {@code floor + b * n}; the floor (round trips that don't
 * depend on size) is learned as the fastest apply so far, kept by the caller.
 */
final class ChunkSizer {

    static final int INITIAL = 2_000;

    private ChunkSizer() {}

    static int initial(int cap) {
        return Math.max(1, Math.min(INITIAL, cap));
    }

    /**
     * @param elapsed how long the apply of {@code current} messages took (zero or less: no measure, so double)
     * @param floor the fastest apply so far (zero: unknown, which gives the plain proportional rule)
     */
    static int next(int current, Duration elapsed, Duration floor, Duration budget, int cap) {
        long upper = Math.min((long) cap, 2L * current);
        long target;
        if (elapsed.isZero() || elapsed.isNegative()) {
            target = upper;
        } else {
            long f = floor.isNegative() || floor.compareTo(budget) >= 0 ? 0 : floor.toNanos();
            long variable = elapsed.toNanos() - f;
            // never grow past the proportional fit to the target time T = f + (budget - f) / 2: the floor is learned
            // from the same apply that is sized, so the fixed-plus-linear model alone says b ~ 0 right after it
            double proportional = current * (f + (budget.toNanos() - f) / 2.0) / elapsed.toNanos();
            double model = variable <= 0 ? Double.MAX_VALUE : current * ((budget.toNanos() - f) / 2.0) / variable;
            target = Math.min(upper, Math.round(Math.min(model, proportional)));
        }
        return (int) Math.max(1, Math.min(cap, target));
    }

    /** The smaller of {@code floor} and {@code took}; a zero {@code floor} is unknown, a non-positive {@code took} is ignored. */
    static Duration floor(Duration floor, Duration took) {
        if (took.isZero() || took.isNegative()) return floor;
        return floor.isZero() || took.compareTo(floor) < 0 ? took : floor;
    }

    /** Half of {@code current}, at least 1. */
    static int halve(int current) {
        return Math.max(1, current / 2);
    }
}
