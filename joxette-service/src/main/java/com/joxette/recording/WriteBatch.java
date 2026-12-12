package com.joxette.recording;

import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import io.micrometer.observation.Observation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * A unit of work submitted to {@link DuckLakeWriteChannel}.
 *
 * <p>Carries both the general-cassette records and the entity routes for a single
 * batch so the drain VT can write both atomically under the serialized connection.
 *
 * <p>{@code sourceRecords} is the full set of Kafka records before routing — used
 * by {@link TopicRecorder} to build Kafka offset commits after a successful write.
 * It is also the basis for the {@code batchWeighted} cost function so that
 * coalescing is bounded by record count rather than routed-record count.
 *
 * <p>{@code partitions} is derived from {@code sourceRecords} and is used during
 * rebalance to scope the drain under KIP-848.
 *
 * <p>The {@code result} future is completed by the drain VT once all writes succeed,
 * or completed exceptionally on the first write failure.  Callers block on
 * {@link CompletableFuture#join()} to propagate backpressure.
 *
 * <p>With the metadata index enabled the batch also carries one {@link TopicIndexPlan} (all of it was routed through one
 * snapshot, so it has one stamp and one {@code from_json} schema) and the {@link IndexedMetadata} of every general
 * record and entity item.
 */
public record WriteBatch(
        String topic,
        Set<TopicPartition> partitions,
        List<ConsumerRecord<String, byte[]>> sourceRecords,   // ALL records (for offset commits)
        List<ConsumerRecord<String, byte[]>> generalRecords,
        List<String> generalMessageTypes,
        List<EntityWriteItem> entityItems,
        CompletableFuture<WriteResult> result,
        Observation parent,                                     // joxette.batch observation; null when untraced
        List<IndexedMetadata> generalMetadata,                  // parallel to generalRecords; null = no index
        TopicIndexPlan indexPlan,                               // null = no index
        long routingGeneration                                  // MessageRouter generation the batch was routed under; 0 = unknown
) {

    public WriteBatch(String topic, Set<TopicPartition> partitions, List<ConsumerRecord<String, byte[]>> sourceRecords,
                      List<ConsumerRecord<String, byte[]>> generalRecords, List<String> generalMessageTypes,
                      List<EntityWriteItem> entityItems, CompletableFuture<WriteResult> result, Observation parent,
                      List<IndexedMetadata> generalMetadata, TopicIndexPlan indexPlan) {
        this(topic, partitions, sourceRecords, generalRecords, generalMessageTypes, entityItems, result, parent,
                generalMetadata, indexPlan, 0L);
    }

    public WriteBatch(String topic, Set<TopicPartition> partitions, List<ConsumerRecord<String, byte[]>> sourceRecords,
                      List<ConsumerRecord<String, byte[]>> generalRecords, List<String> generalMessageTypes,
                      List<EntityWriteItem> entityItems, CompletableFuture<WriteResult> result, Observation parent) {
        this(topic, partitions, sourceRecords, generalRecords, generalMessageTypes, entityItems, result, parent, null, null);
    }

    /** Untraced constructor: keeps pre-telemetry call sites compiling. */
    public WriteBatch(String topic, Set<TopicPartition> partitions, List<ConsumerRecord<String, byte[]>> sourceRecords,
                      List<ConsumerRecord<String, byte[]>> generalRecords, List<String> generalMessageTypes,
                      List<EntityWriteItem> entityItems, CompletableFuture<WriteResult> result) {
        this(topic, partitions, sourceRecords, generalRecords, generalMessageTypes, entityItems, result, null);
    }

    /** Same batch (same result future) with {@code parent} as the trace parent for its write span. */
    public WriteBatch withParent(Observation parent) {
        return new WriteBatch(topic, partitions, sourceRecords, generalRecords, generalMessageTypes, entityItems, result,
                parent, generalMetadata, indexPlan, routingGeneration);
    }

    public static WriteBatch of(String topic, List<ConsumerRecord<String, byte[]>> sourceRecords,
                                List<ConsumerRecord<String, byte[]>> generalRecords, List<String> generalMessageTypes,
                                List<EntityWriteItem> entityItems) {
        return of(topic, sourceRecords, generalRecords, generalMessageTypes, entityItems, null, null);
    }

    public static WriteBatch of(String topic, List<ConsumerRecord<String, byte[]>> sourceRecords,
                                List<ConsumerRecord<String, byte[]>> generalRecords, List<String> generalMessageTypes,
                                List<EntityWriteItem> entityItems, List<IndexedMetadata> generalMetadata,
                                TopicIndexPlan indexPlan) {
        return of(topic, sourceRecords, generalRecords, generalMessageTypes, entityItems, generalMetadata, indexPlan, 0L);
    }

    public static WriteBatch of(String topic, List<ConsumerRecord<String, byte[]>> sourceRecords,
                                List<ConsumerRecord<String, byte[]>> generalRecords, List<String> generalMessageTypes,
                                List<EntityWriteItem> entityItems, List<IndexedMetadata> generalMetadata,
                                TopicIndexPlan indexPlan, long routingGeneration) {
        Set<TopicPartition> partitions = sourceRecords.stream()
                .map(r -> new TopicPartition(r.topic(), r.partition()))
                .collect(Collectors.toUnmodifiableSet());
        return new WriteBatch(topic, partitions, List.copyOf(sourceRecords), generalRecords, generalMessageTypes,
                entityItems, new CompletableFuture<>(), null,
                generalMetadata == null ? null : Collections.unmodifiableList(new ArrayList<>(generalMetadata)), indexPlan, routingGeneration);
    }

    /** The metadata of general record {@code i}, or null without an index. */
    public IndexedMetadata generalMetadataAt(int i) {
        return generalMetadata == null ? null : generalMetadata.get(i);
    }

    /** The batch's constant from_json schema, or null when nothing is indexed. */
    public String metadataSchema() {
        return indexPlan == null || indexPlan.isEmpty() ? null : indexPlan.schema();
    }

    /**
     * Record count used as the cost function in {@code Flow.batchWeighted}.
     * Counts all source records (before routing) so the coalescing budget is
     * proportional to actual Kafka consumption, not just written records.
     */
    public long recordCount() { return sourceRecords.size(); }

    /**
     * Minimum {@code kafka_offset} present in {@link #sourceRecords()} per
     * partition. Used by {@link DuckLakeWriteChannel} as a stable identity for a
     * "poison" batch: the {@code WriteBatch} object itself is a fresh instance on
     * every poll/restart (a new {@link CompletableFuture} each time), but the
     * earliest uncommitted offset per partition is deterministic across restarts
     * because a non-retryable write failure never advances the committed offset.
     */
    public Map<Integer, Long> minOffsetsByPartition() {
        Map<Integer, Long> mins = new HashMap<>();
        for (ConsumerRecord<String, byte[]> r : sourceRecords) {
            mins.merge(r.partition(), r.offset(), Math::min);
        }
        return mins;
    }

    /**
     * Splits this batch into one sub-batch per Kafka partition present in
     * {@link #sourceRecords()}, preserving encounter order within each partition.
     * Each sub-batch's {@code sourceRecords}/{@code generalRecords}/{@code entityItems}
     * are filtered in lockstep so the parallel-indexed general lists stay aligned.
     *
     * <p>Every returned sub-batch has exactly one partition, so
     * {@link #partitions()} on the result is always a singleton set — this is what
     * lets {@link DuckLakeWriteChannel#splitAndProcessByPartition} recurse into
     * {@code processBatch} without ever splitting again.
     *
     * <p>Used by {@link DuckLakeWriteChannel} to isolate a poison partition's
     * records from healthy partitions co-batched with it by upstream coalescing.
     */
    public List<WriteBatch> splitByPartition() {
        Map<Integer, List<ConsumerRecord<String, byte[]>>> byPartition = sourceRecords.stream()
                .collect(Collectors.groupingBy(ConsumerRecord::partition, LinkedHashMap::new, Collectors.toList()));

        List<WriteBatch> subBatches = new ArrayList<>(byPartition.size());
        for (var entry : byPartition.entrySet()) {
            int partition = entry.getKey();
            List<ConsumerRecord<String, byte[]>> partitionGeneralRecords = new ArrayList<>();
            List<String> partitionGeneralMessageTypes = new ArrayList<>();
            List<IndexedMetadata> partitionMetadata = generalMetadata == null ? null : new ArrayList<>();
            for (int i = 0; i < generalRecords.size(); i++) {
                if (generalRecords.get(i).partition() == partition) {
                    partitionGeneralRecords.add(generalRecords.get(i));
                    partitionGeneralMessageTypes.add(generalMessageTypes.get(i));
                    if (partitionMetadata != null) partitionMetadata.add(generalMetadata.get(i));
                }
            }
            List<EntityWriteItem> partitionEntityItems = entityItems.stream()
                    .filter(item -> item.message().partition() == partition)
                    .collect(Collectors.toList());
            subBatches.add(WriteBatch.of(topic, entry.getValue(), partitionGeneralRecords, partitionGeneralMessageTypes,
                    partitionEntityItems, partitionMetadata, indexPlan, routingGeneration).withParent(parent));
        }
        return subBatches;
    }

    /**
     * Returns a new {@code WriteBatch} that merges {@code this} and {@code other},
     * concatenating all lists in order. The result future is fresh.
     *
     * <p>Used by {@link TopicRecorder}'s {@code batchWeighted} coalescing step. Both batches must come from the same
     * routing config (same stamp, or both unindexed); an unindexed side's general records get null metadata.
     *
     * @throws IllegalArgumentException when the two batches carry different index stamps
     */
    public WriteBatch mergeWith(WriteBatch other) {
        if (!Objects.equals(stampOf(indexPlan), stampOf(other.indexPlan))) {
            throw new IllegalArgumentException("cannot merge write batches routed with different index stamps");
        }
        var src  = concat(sourceRecords,       other.sourceRecords);
        var gen  = concat(generalRecords,      other.generalRecords);
        var types = concat(generalMessageTypes, other.generalMessageTypes);
        var ent  = concat(entityItems,         other.entityItems);
        List<IndexedMetadata> metadata = generalMetadata == null && other.generalMetadata == null ? null
                : concat(padded(this), padded(other));
        var parts = new HashSet<>(partitions);
        parts.addAll(other.partitions);
        return new WriteBatch(topic, Set.copyOf(parts),
                List.copyOf(src), List.copyOf(gen), List.copyOf(types),
                List.copyOf(ent), new CompletableFuture<>(), parent,
                metadata == null ? null : Collections.unmodifiableList(metadata),
                indexPlan != null ? indexPlan : other.indexPlan,
                Math.min(routingGeneration, other.routingGeneration));
    }

    private static String stampOf(TopicIndexPlan plan) {
        return plan == null ? null : plan.stamp();
    }

    private static List<IndexedMetadata> padded(WriteBatch b) {
        return b.generalMetadata != null ? b.generalMetadata
                : new ArrayList<>(Collections.nCopies(b.generalRecords.size(), (IndexedMetadata) null));
    }

    private static <T> List<T> concat(List<T> a, List<T> b) {
        var merged = new ArrayList<T>(a.size() + b.size());
        merged.addAll(a); merged.addAll(b);
        return merged;
    }

    /** One entity-route write: the routes to persist, the message they came from and its metadata (null = none). */
    public record EntityWriteItem(List<EntityRoute> routes, KafkaMessage message, IndexedMetadata metadata) {
        public EntityWriteItem(List<EntityRoute> routes, KafkaMessage message) {
            this(routes, message, null);
        }
    }
}
