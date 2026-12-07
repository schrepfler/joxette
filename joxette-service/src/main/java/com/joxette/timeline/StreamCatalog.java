package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Checks a {@link StreamQuery} against the config tables, read through the executor (a
 * duplicated connection), so validation never waits on the shared monitor either.
 */
public class StreamCatalog {

    private static final Logger log = LoggerFactory.getLogger(StreamCatalog.class);

    /** The {@code entity_type_configs.bucket_count} column default. */
    static final int DEFAULT_BUCKETS = 256;

    private record TopicRow(String mode, boolean paused) {}

    private final StreamQueryExecutor executor;
    private final StreamSql sql;
    private final Set<String> warnedTypes = ConcurrentHashMap.newKeySet();

    public StreamCatalog(StreamQueryExecutor executor, StreamSql sql) {
        this.executor = executor;
        this.sql = sql;
    }

    public ResolvedSource resolve(StreamQuery q) {
        ResolvedSource base = switch (q.source()) {
            case StreamSource.Topics t -> resolveTopics(t.topics());
            case StreamSource.Entity e -> resolveEntity(e.type(), e.id());
            case StreamSource.EntityType t -> resolveEntityType(t.type());
        };
        String laneType = q.entityDimensionType();
        if (laneType != null && base.entityType() != null) {
            // the rows already are that type's table: entity_id is the dimension, no entity lanes needed
            String type = base.entityType().type();
            if (!type.equals(laneType)) {
                String field = q.lanesBy().kind() == StreamDimension.Kind.ENTITY ? "lanesBy" : "colourBy";
                throw ValidationException.field(field, "an entity type source only has entity:" + type);
            }
        } else if (laneType != null) {
            String field = q.lanesBy().kind() == StreamDimension.Kind.ENTITY ? "lanesBy" : "colourBy";
            if (base.isEntity()) {
                throw ValidationException.field(field, "entity:<type> needs a topics source; an entity source is one entity");
            }
            if (!entityTypesForTopics(base.laneTopics()).contains(laneType)) {
                throw ValidationException.field(field, "no source topic is routed to entity type '" + laneType + "'");
            }
            base = base.withEntityLanes(new ResolvedSource.EntityLanes(laneType, "lake.main.entity_" + laneType));
        }
        Map<String, Integer> buckets = new LinkedHashMap<>();
        for (String type : q.entityFilterTypes()) buckets.put(type, entityBuckets(type));
        return buckets.isEmpty() ? base : base.withFilterBuckets(buckets);
    }

    /** The configured bucket count of {@code type} (0/NULL falls back to the default); 404 when the type is unknown. */
    public int entityBuckets(String type) {
        // Distinguish "no such type" (404) from a NULL/non-positive bucket_count (fallback).
        record Found(boolean exists, int buckets) {}
        Found found = executor.query(sql.entityTypeBuckets(type), rs -> {
            if (!rs.next()) return new Found(false, 0);
            int b = rs.getInt(1);
            return new Found(true, rs.wasNull() ? 0 : b);
        });
        if (!found.exists()) throw ResourceNotFoundException.entityType(type);
        return safeBuckets(type, found.buckets());
    }

    private ResolvedSource resolveTopics(List<String> topics) {
        Map<String, TopicRow> rows = topicRows(topics);
        Map<String, Boolean> paused = new LinkedHashMap<>();
        for (String t : topics) {
            TopicRow row = rows.get(t);
            if (row == null) throw ResourceNotFoundException.topic(t);
            if ("entity_only".equals(row.mode())) {
                throw ValidationException.field("topics", "'" + t + "' records entity cassettes only (mode entity_only); "
                        + "open one of its entities instead");
            }
            paused.put(t, row.paused());
        }
        return ResolvedSource.ofTopics(topics, paused);
    }

    private ResolvedSource resolveEntity(String type, String id) {
        int buckets = entityBuckets(type);
        List<String> routed = entitySourceTopics(type);
        return ResolvedSource.ofEntity(type, id, buckets, routed, pausedFlags(routed));
    }

    private ResolvedSource resolveEntityType(String type) {
        entityBuckets(type);   // 404 for an unknown type
        List<String> routed = entitySourceTopics(type);
        return ResolvedSource.ofEntityType(type, routed, pausedFlags(routed));
    }

    private List<String> entitySourceTopics(String type) {
        return executor.query(sql.entitySourceTopics(type), rs -> {
            List<String> out = new ArrayList<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        });
    }

    private Map<String, Boolean> pausedFlags(List<String> topics) {
        Map<String, Boolean> paused = new HashMap<>();
        topicRows(topics).forEach((t, row) -> paused.put(t, row.paused()));
        return paused;
    }

    /**
     * Zero (or NULL) would make {@code computeBucket} divide by zero; fall back to the column
     * default and warn once per entity type. Negative counts pass through unchanged so routing
     * matches the recorder and EntityReplayService.
     */
    int safeBuckets(String type, int configured) {
        if (configured != 0) return configured;
        if (warnedTypes.add(type)) {
            log.warn("entity type '{}' has bucket_count {}; using the default {} for the stream timeline",
                    type, configured, DEFAULT_BUCKETS);
        }
        return DEFAULT_BUCKETS;
    }

    /** RECORDING, PAUSED, or REMOVED (no longer in {@code topic_configs}) per topic. */
    public Map<String, LaneStatus.State> laneStates(List<String> topics) {
        Map<String, TopicRow> rows = topicRows(topics);
        Map<String, LaneStatus.State> states = new HashMap<>();
        for (String t : topics) {
            TopicRow row = rows.get(t);
            states.put(t, row == null ? LaneStatus.State.REMOVED : row.paused() ? LaneStatus.State.PAUSED : LaneStatus.State.RECORDING);
        }
        return states;
    }

    public List<String> entityTypesForTopics(List<String> topics) {
        if (topics.isEmpty()) return List.of();
        return executor.query(sql.entityTypesForTopics(topics), rs -> {
            List<String> out = new ArrayList<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        });
    }

    /** Entity types routed from {@code topics} with the bucket counts the recorder uses (0/NULL falls back to the default). */
    public List<StreamSql.EntityTypeBuckets> entityTypeBucketsForTopics(List<String> topics) {
        if (topics.isEmpty()) return List.of();
        return executor.query(sql.entityTypeBucketsForTopics(topics), rs -> {
            List<StreamSql.EntityTypeBuckets> out = new ArrayList<>();
            while (rs.next()) {
                String type = rs.getString("entity_type");
                out.add(new StreamSql.EntityTypeBuckets(type, safeBuckets(type, rs.getInt("bucket_count"))));
            }
            return out;
        });
    }

    private Map<String, TopicRow> topicRows(List<String> topics) {
        if (topics.isEmpty()) return Map.of();
        return executor.query(sql.topicConfigs(topics), rs -> {
            Map<String, TopicRow> out = new HashMap<>();
            while (rs.next()) out.put(rs.getString("topic"), new TopicRow(rs.getString("mode"), rs.getBoolean("paused")));
            return out;
        });
    }
}
