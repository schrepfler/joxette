package com.joxette.timeline;

import com.joxette.db.SchemaManager;
import com.joxette.replay.MessageRouter;

import java.util.List;
import java.util.Map;

/**
 * A source checked against the config tables: the tables to read, the entity bucket, the
 * topics whose lanes it shows, and which of those topics are paused.
 */
public record ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused) {

    public record TopicTable(String topic, String table) {}

    public record EntityTable(String type, String id, String table, int bucket, List<String> routedTopics) {
        public EntityTable {
            routedTopics = List.copyOf(routedTopics);
        }
    }

    public ResolvedSource {
        topics = List.copyOf(topics);
        paused = Map.copyOf(paused);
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

    public boolean isEntity() {
        return entity != null;
    }

    /** The topics whose recorder state the view reports (lane-status). */
    public List<String> laneTopics() {
        return isEntity() ? entity.routedTopics() : topics.stream().map(TopicTable::topic).toList();
    }
}
