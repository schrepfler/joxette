package com.joxette.reroute;

import java.time.Instant;
import java.util.Comparator;

/**
 * A recorded message's logical position: (partition, offset) within the job's topic plus its {@code kafka_timestamp}.
 * Re-route jobs order positions by {@code (kafka_timestamp, kafka_partition, kafka_offset)} (spec 11.4 step 1), so a
 * chunk can be cut down to one message, also inside one millisecond. Copies of a redelivered message share a position.
 */
public record Position(int partition, long offset, Instant kafkaTimestamp) implements Comparable<Position> {

    public static final Comparator<Position> ORDER = Comparator.comparing(Position::kafkaTimestamp)
            .thenComparingInt(Position::partition)
            .thenComparingLong(Position::offset);

    public Position {
        java.util.Objects.requireNonNull(kafkaTimestamp, "kafkaTimestamp");
    }

    /** {@code kafka_timestamp} in epoch microseconds, as bound to DuckDB ({@code make_timestamptz}). */
    public long micros() {
        return kafkaTimestamp.getEpochSecond() * 1_000_000L + kafkaTimestamp.getNano() / 1_000;
    }

    static Instant ofMicros(long micros) {
        return Instant.EPOCH.plus(micros, java.time.temporal.ChronoUnit.MICROS);
    }

    @Override
    public int compareTo(Position o) {
        return ORDER.compare(this, o);
    }
}
