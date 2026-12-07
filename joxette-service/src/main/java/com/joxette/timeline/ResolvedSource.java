package com.joxette.timeline;

import com.joxette.db.SchemaManager;
import com.joxette.replay.MessageRouter;

import java.util.List;
import java.util.Map;

/**
 * A source checked against the config tables: the tables to read, the entity bucket, the
 * topics whose lanes it shows, and which of those topics are paused. With an entity:<type>
 * dimension the rows come from that type's entity table; hide and only filters on entities carry their
 * types' bucket counts. An entity type source reads its whole entity table ({@link #entityType()}).
 */
public record ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused,
                             EntityLanes entityLanes, Map<String, Integer> filterBuckets, EntityTypeTable entityType) {

    public record TopicTable(String topic, String table) {}

    /** A topics source read through one entity type's table: lanes or colour by entity:<type>. */
    public record EntityLanes(String type, String table) {}

    public record EntityTable(String type, String id, String table, int bucket, List<String> routedTopics) {
        public EntityTable {
            routedTopics = List.copyOf(routedTopics);
        }
    }

    /** Every entity of one type: the whole table, every topic. {@code routedTopics} only feed lane status. */
    public record EntityTypeTable(String type, String table, List<String> routedTopics) {
        public EntityTypeTable {
            routedTopics = List.copyOf(routedTopics);
        }
    }

    public ResolvedSource {
        topics = List.copyOf(topics);
        paused = Map.copyOf(paused);
        filterBuckets = filterBuckets == null ? Map.of() : Map.copyOf(filterBuckets);
    }

    public ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused) {
        this(source, topics, entity, paused, null, Map.of(), null);
    }

    public ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused,
                          EntityLanes entityLanes, Map<String, Integer> filterBuckets) {
        this(source, topics, entity, paused, entityLanes, filterBuckets, null);
    }

    public ResolvedSource withEntityLanes(EntityLanes lanes) {
        return new ResolvedSource(source, topics, entity, paused, lanes, filterBuckets, entityType);
    }

    /** Bucket counts of the entity types named by hide and only filters, for bucket pruning. */
    public ResolvedSource withFilterBuckets(Map<String, Integer> buckets) {
        return new ResolvedSource(source, topics, entity, paused, entityLanes, buckets, entityType);
    }

    public static ResolvedSource ofTopics(List<String> topics, Map<String, Boolean> paused) {
        List<TopicTable> tables = topics.stream()
                .map(t -> new TopicTable(t, "lake.main.general_" + SchemaManager.normalize(t)))
                .toList();
        return new ResolvedSource(new StreamSource.Topics(topics), tables, null, paused);
    }

    public static ResolvedSource ofEntity(String type, String id, int buckets, List<String> routedTopics,
                                          Map<String, Boolean> paused) {
        SchemaManager.validateEntityType(type);
        EntityTable table = new EntityTable(type, id, "lake.main.entity_" + type,
                MessageRouter.computeBucket(type, id, buckets), routedTopics);
        return new ResolvedSource(new StreamSource.Entity(type, id), List.of(), table, paused);
    }

    public static ResolvedSource ofEntityType(String type, List<String> routedTopics, Map<String, Boolean> paused) {
        SchemaManager.validateEntityType(type);
        EntityTypeTable table = new EntityTypeTable(type, "lake.main.entity_" + type, routedTopics);
        return new ResolvedSource(new StreamSource.EntityType(type), List.of(), null, paused, null, Map.of(), table);
    }

    public boolean isEntity() {
        return entity != null;
    }

    /** The topics whose recorder state the view reports (lane-status). */
    public List<String> laneTopics() {
        if (entityType != null) return entityType.routedTopics();
        return isEntity() ? entity.routedTopics() : topics.stream().map(TopicTable::topic).toList();
    }
}
