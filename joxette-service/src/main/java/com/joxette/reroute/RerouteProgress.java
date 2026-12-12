package com.joxette.reroute;

import java.time.Instant;

/**
 * Progress of a re-route job. Chunks are sized adaptively, so message counts are the meaningful measure.
 * {@code lastApplied} is the last position of the last applied chunk: a resume continues after it (spec 11.12).
 */
public record RerouteProgress(long chunksDone, long messagesTotal, long messagesDone, Chunk currentChunk,
                              Segment segment, Long etaSeconds, Position lastApplied) {

    public RerouteProgress(long chunksDone, long messagesTotal, long messagesDone, Chunk currentChunk, Segment segment,
                           Long etaSeconds) {
        this(chunksDone, messagesTotal, messagesDone, currentChunk, segment, etaSeconds, null);
    }

    public record Chunk(Instant from, Instant to) {}

    public record Segment(int index, int count, Instant from, Instant to) {}

    public static RerouteProgress initial() {
        return new RerouteProgress(0, 0, 0, null, null, null, null);
    }
}
