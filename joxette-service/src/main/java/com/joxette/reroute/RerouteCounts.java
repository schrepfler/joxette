package com.joxette.reroute;

/** The counters of a re-route job (spec 11.12, plus {@code noSource}). */
public record RerouteCounts(
        long messagesRead, long entityRowsDeleted, long entityRowsInserted, long entityRowsUpdated, long idsChanged,
        long generalRowsUpdated, long messageTypesChanged, long metadataNulled, long skippedErased, long skippedExpired,
        long skippedTruncated, long keptUnmatched, long noSource, long conflictRetries, long replans, long pauses,
        long pauseFailures, long pausedMillis) {

    public static RerouteCounts zero() {
        return new RerouteCounts(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }
}
