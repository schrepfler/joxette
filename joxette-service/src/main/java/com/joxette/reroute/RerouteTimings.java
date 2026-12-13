package com.joxette.reroute;

/**
 * Test seam (the re-route benchmark): where a job's time goes, phase by phase, on the job's thread. A no-op in
 * production. Within a chunk the phases come in the order {@code GAP, CHECKS, READ, DESIRED, LOCKS, APPLY}, then, for an
 * applied chunk, {@code DELTAS, PROGRESS}, and when a flush is due {@code GAP, FLUSH}; a segment ends with
 * {@code GAP, FLUSH} (when its tables were written since their last flush) and {@code COMPACTION_REQUEST}.
 */
@FunctionalInterface
interface RerouteTimings {

    enum Phase {
        /** The window's oldest row and the segment boundaries. */
        SEGMENTS,
        /** One segment's plan (positions and stored rows into the temporary tables). */
        PLAN,
        /** Waiting {@code pause-min-gap} after the previous apply. */
        GAP,
        /** Cancel, superseded and sink checks before a chunk. */
        CHECKS,
        /** Reading the chunk's sources and stored rows ({@link ChunkSource#load}). */
        READ,
        /** Computing D ({@link DesiredRows#compute}). */
        DESIRED,
        /** Taking the chunk's locks. */
        LOCKS,
        /** {@link ChunkApply#apply}: queue wait behind the write channel plus the maintenance task. */
        APPLY,
        /** The {@code known_entities} deltas of an applied chunk. */
        DELTAS,
        /** Writing the job's progress after an applied chunk. */
        PROGRESS,
        /** A due flush of the job's tables ({@link JobFlush}): its locks and the maintenance tasks. */
        FLUSH,
        /** Requesting the post-segment compaction (the run itself is asynchronous). */
        COMPACTION_REQUEST,
        /** The {@code known_entities} rebuild at the end of a whole-topic job. */
        REBUILD
    }

    RerouteTimings NONE = (phase, nanos) -> { };

    void record(Phase phase, long nanos);

    /** Records the time since {@code startNanos} ({@link System#nanoTime()}) and returns now. */
    default long since(Phase phase, long startNanos) {
        long now = System.nanoTime();
        record(phase, now - startNanos);
        return now;
    }
}
