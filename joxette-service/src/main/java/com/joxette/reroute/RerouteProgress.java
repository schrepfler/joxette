package com.joxette.reroute;

import java.time.Instant;

/** Progress of a re-route job. Chunks are sized adaptively, so message counts are the meaningful measure. */
public record RerouteProgress(long chunksDone, long messagesTotal, long messagesDone, Chunk currentChunk,
                              Segment segment, Long etaSeconds) {

    public record Chunk(Instant from, Instant to) {}

    public record Segment(int index, int count, Instant from, Instant to) {}

    public static RerouteProgress initial() {
        return new RerouteProgress(0, 0, 0, null, null, null);
    }
}
