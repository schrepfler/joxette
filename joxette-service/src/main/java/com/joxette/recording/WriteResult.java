package com.joxette.recording;

/**
 * Outcome of a single {@link WriteBatch} processed by {@link DuckLakeWriteChannel}.
 *
 * @param topic               the batch's topic
 * @param recordsWritten      rows written — general-cassette rows plus entity routes.
 *                            A single source message can fan out into more than one row
 *                            (one general row and N entity routes for {@code both}/
 *                            {@code entity_only} mode topics), so this is a row count,
 *                            not a source-message count.
 * @param sourceRecordsWritten count of distinct source Kafka messages actually written —
 *                            {@code batch.sourceRecords().size()} on a fully successful
 *                            write, {@code 0} on a quarantined batch. Use this (not
 *                            {@code recordsWritten}) for any "messages written" accounting
 *                            that must stay comparable to "messages consumed", e.g.
 *                            {@code TopicRecorder.messagesWritten} and the
 *                            {@code joxette.messages.written} metric.
 * @param quarantined         {@code true} when the batch (or, for a batch split by partition,
 *                            at least one of its partitions) was quarantined — dropped after
 *                            repeated non-retryable failures and committed past. Surfaced as
 *                            {@code quarantined=true} on the {@code joxette.write} span.
 */
public record WriteResult(String topic, int recordsWritten, int sourceRecordsWritten, boolean quarantined) {

    public WriteResult(String topic, int recordsWritten, int sourceRecordsWritten) {
        this(topic, recordsWritten, sourceRecordsWritten, false);
    }

    /** Result of a quarantined batch: nothing written. */
    public static WriteResult quarantined(String topic) {
        return new WriteResult(topic, 0, 0, true);
    }
}
