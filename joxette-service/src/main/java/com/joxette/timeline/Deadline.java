package com.joxette.timeline;

import java.time.Duration;

/** One caller deadline shared by several statements (spec 7.2: both sampling queries and compare share 10 s). */
public record Deadline(long atNanos, Duration budget) {

    public static Deadline in(Duration budget) {
        return new Deadline(System.nanoTime() + budget.toNanos(), budget);
    }

    public long remainingNanos() {
        return atNanos - System.nanoTime();
    }

    public Duration remaining() {
        return Duration.ofNanos(Math.max(0, remainingNanos()));
    }

    public boolean expired() {
        return remainingNanos() <= 0;
    }
}
