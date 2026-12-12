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

    /** One applied chunk's row counts and the messages it read. */
    static RerouteCounts ofChunk(ChunkDiff.Counts n, long messagesRead) {
        return new RerouteCounts(messagesRead, n.entityRowsDeleted(), n.entityRowsInserted(), n.entityRowsUpdated(),
                n.idsChanged(), n.generalRowsUpdated(), n.messageTypesChanged(), n.metadataNulled(), n.skippedErased(),
                n.skippedExpired(), n.skippedTruncated(), n.keptUnmatched(), n.noSource(), 0, 0, 0, 0, 0);
    }

    /** The job loop's own counters. */
    static RerouteCounts ofLoop(long conflictRetries, long replans, long pauses, long pauseFailures, long pausedMillis) {
        return new RerouteCounts(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, conflictRetries, replans, pauses, pauseFailures,
                pausedMillis);
    }

    RerouteCounts plus(RerouteCounts o) {
        return new RerouteCounts(messagesRead + o.messagesRead, entityRowsDeleted + o.entityRowsDeleted,
                entityRowsInserted + o.entityRowsInserted, entityRowsUpdated + o.entityRowsUpdated, idsChanged + o.idsChanged,
                generalRowsUpdated + o.generalRowsUpdated, messageTypesChanged + o.messageTypesChanged,
                metadataNulled + o.metadataNulled, skippedErased + o.skippedErased, skippedExpired + o.skippedExpired,
                skippedTruncated + o.skippedTruncated, keptUnmatched + o.keptUnmatched, noSource + o.noSource,
                conflictRetries + o.conflictRetries, replans + o.replans, pauses + o.pauses,
                pauseFailures + o.pauseFailures, pausedMillis + o.pausedMillis);
    }

    /** Span attributes, snake_case, one per counter. */
    java.util.Map<String, Object> attributes() {
        java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("messages_read", messagesRead);
        m.put("entity_rows_deleted", entityRowsDeleted);
        m.put("entity_rows_inserted", entityRowsInserted);
        m.put("entity_rows_updated", entityRowsUpdated);
        m.put("ids_changed", idsChanged);
        m.put("general_rows_updated", generalRowsUpdated);
        m.put("message_types_changed", messageTypesChanged);
        m.put("metadata_nulled", metadataNulled);
        m.put("skipped_erased", skippedErased);
        m.put("skipped_expired", skippedExpired);
        m.put("skipped_truncated", skippedTruncated);
        m.put("kept_unmatched", keptUnmatched);
        m.put("no_source", noSource);
        m.put("conflict_retries", conflictRetries);
        m.put("replans", replans);
        m.put("pauses", pauses);
        m.put("pause_failures", pauseFailures);
        m.put("paused_millis", pausedMillis);
        return m;
    }
}
