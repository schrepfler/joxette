package com.joxette.reroute;

import java.time.Instant;

/**
 * One piece of a job's window, planned and applied on its own (delta spec 5.2): the rows with {@code kafka_timestamp} in
 * {@code [from, to)} and, for a piece of a day too large for one segment, position (see {@link Position#ORDER}) at or
 * after {@code lower} and before {@code upper} (null = unbounded). Segments of one window are contiguous and disjoint,
 * oldest first.
 *
 * @param entityOnly whether the source is the topic's rows in entity tables (an {@code entity_only} topic) instead of
 *                   its general table (spec 11.3)
 * @param rows       the rows counted for it when the window was cut (copies of a position included)
 */
public record Segment(String topic, boolean entityOnly, Instant from, Instant to, Position lower, Position upper,
                      long rows) {

    /** Whether the segment holds a row at {@code p}. */
    public boolean contains(Position p) {
        Instant ts = p.kafkaTimestamp();
        if (ts.isBefore(from) || !ts.isBefore(to)) return false;
        if (lower != null && p.compareTo(lower) < 0) return false;
        return upper == null || p.compareTo(upper) < 0;
    }
}
