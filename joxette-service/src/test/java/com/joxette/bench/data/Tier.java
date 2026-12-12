package com.joxette.bench.data;

import java.time.Duration;

/** Synthetic dataset sizes: S0 is the smoke tier; S1 default, S2 full, S3 only with {@code -Dbench.tier=S3}. */
public enum Tier {
    S0(10_000, Duration.ofHours(1)),
    S1(1_000_000, Duration.ofDays(1)),
    S2(10_000_000, Duration.ofDays(7)),
    S3(50_000_000, Duration.ofDays(30));

    private final long messages;
    private final Duration span;

    Tier(long messages, Duration span) {
        this.messages = messages;
        this.span = span;
    }

    public long messages() { return messages; }

    /** The time span the messages' timestamps cover, ending at the generator's {@code end}. */
    public Duration span() { return span; }
}
