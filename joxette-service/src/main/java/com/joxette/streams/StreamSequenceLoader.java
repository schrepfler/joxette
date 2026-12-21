package com.joxette.streams;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.KafkaKeyText;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.Order;
import com.joxette.replay.TopicReplayService;
import com.joxette.replay.transform.TransformPipeline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * The one place a SOL stream's entity sequence is loaded, so the preview and the replay
 * cannot disagree about which events a query sees.
 *
 * <p>Batched loads ({@link #loadPage}, {@link #loadEntities}) run on the {@code solQueryExecutor} (per-query
 * duplicates of the streams connection), never on the shared connection: one statement picks a page of entity ids,
 * one more loads all their rows. They return, entity by entity, what {@link EntityReplayService}'s ASC per-entity
 * query with dedup {@code OFFSET} returns.
 */
@Component
public class StreamSequenceLoader {

    /** Window and message-type filter of one load: the window {@code [from, to]} is inclusive at both ends. */
    public record LoadOptions(Instant from, Instant to, List<String> messageTypes) {

        public static LoadOptions of(StreamDefinition.SourceOptions s, Instant fromOverride, Instant toOverride) {
            if (s != null) {
                if (s.lastN() != null) {
                    throw new ValidationException("lastN is not supported for SOL streams");
                }
                if (s.dedup() != null && s.dedup() != DedupPolicy.OFFSET) {
                    throw new ValidationException("dedup '" + s.dedup().getValue()
                            + "' is not supported for SOL streams (only offset)");
                }
            }
            Instant from = fromOverride != null ? fromOverride : (s == null ? null : s.from());
            Instant to = toOverride != null ? toOverride : (s == null ? null : s.to());
            List<String> types = s == null ? null : s.messageTypes();
            return new LoadOptions(from, to, types == null || types.isEmpty() ? null : types);
        }
    }

    /**
     * One entity's events in ascending order; {@code ixDims} is parallel to {@code records} (the {@code ix_} dims of
     * each record, empty when the plan names none).
     */
    public record LoadedSequence(String entityId, List<EntityRecord> records, List<Map<String, Object>> ixDims) {}

    /** Whole entities in {@code entity_id} order; {@code lastEntityId} is the keyset for the next page. */
    public record SequencePage(List<LoadedSequence> sequences, String lastEntityId, boolean hasMore) {}

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int DEFAULT_BUCKETS = 256;
    /** The payload as JSON, NULL when it is not UTF-8 or not JSON. */
    private static final String PAYLOAD_JSON = "TRY(decode(kafka_value)::JSON)";
    private static final String IS_OBJECT = "coalesce(json_type(" + PAYLOAD_JSON + ") = 'OBJECT', false)";

    private final EntityReplayService entities;
    private final StreamQueryExecutor sol;

    /** Per-entity loads only, through {@link EntityReplayService} (tests); the batched loads need an executor. */
    public StreamSequenceLoader(EntityReplayService entities) {
        this(entities, null);
    }

    @Autowired
    public StreamSequenceLoader(EntityReplayService entities, @Qualifier("solQueryExecutor") StreamQueryExecutor sol) {
        this.entities = entities;
        this.sol = sol;
    }

    /** Loads one entity's events in ascending order with the identity pipeline. */
    public List<EntityRecord> load(String entityType, String entityId, LoadOptions o) throws SQLException {
        if (sol != null) {
            List<LoadedSequence> loaded = loadEntities(entityType, List.of(entityId), o, SolFieldPlan.FULL);
            return loaded.isEmpty() ? List.of() : loaded.getFirst().records();
        }
        List<EntityRecord> out = new ArrayList<>();
        entities.streamEntityEvents(entityType, entityId, o.from(), o.to(), out::add,
                TransformPipeline.IDENTITY, "", Order.ASC, null, null, o.messageTypes());
        return out;
    }

    /**
     * The entities after {@code afterEntityId} ({@code null} = from the first) with at least one event in the window
     * and types, at most {@code pageSize} of them, each with all its events. A missing table gives an empty page.
     */
    public SequencePage loadPage(String entityType, LoadOptions o, SolFieldPlan plan, String afterEntityId, int pageSize) {
        String table = table(entityType);
        List<Object> binds = new ArrayList<>();
        binds.add(entityType);
        StringBuilder inner = new StringBuilder("SELECT DISTINCT entity_id FROM ").append(table).append(" WHERE 1=1");
        appendWindow(inner, binds, o);
        if (afterEntityId != null) {
            inner.append(" AND entity_id > ?");
            binds.add(afterEntityId);
        }
        inner.append(" ORDER BY entity_id LIMIT ").append(Math.max(pageSize, 0) + 1);
        // The bucket count rides along, so a page stays two statements.
        String sql = "SELECT entity_id, coalesce((SELECT bucket_count FROM entity_type_configs WHERE entity_type = ?), "
                + DEFAULT_BUCKETS + ") AS bucket_count FROM (" + inner + ") ORDER BY entity_id";
        record Ids(List<String> ids, int buckets) {}
        Ids found;
        try {
            found = sol.query(new SqlQuery(sql, binds), rs -> {
                List<String> ids = new ArrayList<>();
                int buckets = DEFAULT_BUCKETS;
                while (rs.next()) {
                    ids.add(rs.getString(1));
                    buckets = rs.getInt(2);
                }
                return new Ids(ids, buckets);
            });
        } catch (UpstreamUnavailableException e) {
            if (isMissingTable(e)) return new SequencePage(List.of(), null, false);
            throw e;
        }
        boolean hasMore = found.ids().size() > pageSize;
        List<String> ids = hasMore ? found.ids().subList(0, pageSize) : found.ids();
        if (ids.isEmpty()) return new SequencePage(List.of(), null, false);
        return new SequencePage(rows(entityType, ids, found.buckets(), o, plan), ids.getLast(), hasMore);
    }

    /** The given entities' events, in {@code entityIds} order; entities without events in the window are omitted. */
    public List<LoadedSequence> loadEntities(String entityType, List<String> entityIds, LoadOptions o, SolFieldPlan plan) {
        String table = table(entityType);
        if (entityIds.isEmpty()) return List.of();
        int buckets = sol.query(new SqlQuery(
                "SELECT bucket_count FROM entity_type_configs WHERE entity_type = ?", List.of(entityType)),
                rs -> rs.next() ? rs.getInt(1) : DEFAULT_BUCKETS);
        List<LoadedSequence> loaded;
        try {
            loaded = rows(entityType, entityIds, buckets, o, plan);
        } catch (UpstreamUnavailableException e) {
            if (isMissingTable(e)) return List.of();
            throw e;
        }
        Map<String, LoadedSequence> byId = new LinkedHashMap<>();
        loaded.forEach(s -> byId.put(s.entityId(), s));
        List<LoadedSequence> out = new ArrayList<>();
        for (String id : new LinkedHashSet<>(entityIds)) {
            LoadedSequence s = byId.get(id);
            if (s != null) out.add(s);
        }
        return out;
    }

    /** Distinct entities with at least one event in the window and types; 0 when the table is missing. */
    public long countEntities(String entityType, LoadOptions o) {
        List<Object> binds = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT COUNT(DISTINCT entity_id) FROM ").append(table(entityType))
                .append(" WHERE 1=1");
        appendWindow(sql, binds, o);
        try {
            return sol.query(new SqlQuery(sql.toString(), binds), rs -> rs.next() ? rs.getLong(1) : 0L);
        } catch (UpstreamUnavailableException e) {
            if (isMissingTable(e)) return 0;
            throw e;
        }
    }

    /** The lake's current snapshot id. */
    public long snapshotId() {
        return sol.query(new SqlQuery("SELECT id FROM lake.current_snapshot()", List.of()), rs -> {
            if (!rs.next()) throw new SQLException("no current snapshot");
            return rs.getLong(1);
        });
    }

    // -------------------------------------------------------------------------
    // Rows
    // -------------------------------------------------------------------------

    /**
     * All events of {@code ids} in one statement, grouped by entity in {@code entity_id} order. Matches the per-entity
     * replay query: window and types in WHERE, then dedup on (topic, partition, offset) keeping the latest recorded
     * copy, ordered by (kafka_timestamp, recorded_at, topic, partition, offset).
     */
    private List<LoadedSequence> rows(String entityType, List<String> ids, int bucketCount, LoadOptions o,
                                      SolFieldPlan plan) {
        List<Object> binds = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT entity_id, message_type, topic, kafka_partition, kafka_offset, ")
                .append("kafka_timestamp, recorded_at, ").append(KafkaKeyText.SQL).append(" AS kafka_key, headers, ");
        boolean narrow = !plan.fullPayload();
        if (narrow) {
            // Objects come back as the picked keys (SQL NULL = key missing); anything else keeps its raw bytes.
            sql.append(IS_OBJECT).append(" AS v_obj, CASE WHEN ").append(IS_OBJECT)
                    .append(" THEN NULL ELSE kafka_value END AS kafka_value");
            if (!plan.payloadKeys().isEmpty()) {
                sql.append(", json_extract(").append(PAYLOAD_JSON).append(", [")
                        .append(String.join(", ", Collections.nCopies(plan.payloadKeys().size(), "?")))
                        .append("])::VARCHAR[] AS v_picks");
                for (String k : plan.payloadKeys()) binds.add(jsonPath(k));
            }
        } else {
            sql.append("kafka_value");
        }
        sql.append(" FROM ").append(table(entityType)).append(" WHERE entity_id IN (")
                .append(String.join(", ", Collections.nCopies(ids.size(), "?"))).append(')');
        binds.addAll(ids);
        TreeSet<Integer> buckets = new TreeSet<>();
        for (String id : ids) buckets.add(MessageRouter.computeBucket(entityType, id, bucketCount));
        sql.append(" AND bucket IN (").append(String.join(", ", buckets.stream().map(String::valueOf).toList())).append(')');
        appendWindow(sql, binds, o);
        sql.append(" QUALIFY row_number() OVER (PARTITION BY entity_id, topic, kafka_partition::BIGINT, kafka_offset")
                .append(" ORDER BY recorded_at DESC) = 1")
                .append(" ORDER BY entity_id, kafka_timestamp, recorded_at, topic, kafka_partition, kafka_offset");
        boolean picks = narrow && !plan.payloadKeys().isEmpty();
        Map<String, List<EntityRecord>> byEntity = sol.query(new SqlQuery(sql.toString(), binds), rs -> {
            Map<String, List<EntityRecord>> out = new LinkedHashMap<>();
            while (rs.next()) {
                EntityRecord r = record(rs, narrow ? value(rs, plan.payloadKeys(), picks) : encode(rs.getBytes("kafka_value")));
                out.computeIfAbsent(r.entityId(), k -> new ArrayList<>()).add(r);
            }
            return out;
        });
        List<LoadedSequence> out = new ArrayList<>(byEntity.size());
        byEntity.forEach((id, records) -> out.add(new LoadedSequence(id, records, ixDims(records, plan))));
        return out;
    }

    /** The {@code ix_} dims of each record: none are read yet (index fields come with {@code IndexFieldColumns}). */
    private static List<Map<String, Object>> ixDims(List<EntityRecord> records, SolFieldPlan plan) {
        return Collections.nCopies(records.size(), Map.of());
    }

    /** As the per-entity replay returns it (through {@code ReplayMessage}): no headers is {@code null}, not empty. */
    private static EntityRecord record(ResultSet rs, String value) throws SQLException {
        List<CassetteRecord.Header> headers = TopicReplayService.mapHeaders(rs.getObject("headers"));
        return new EntityRecord(
                rs.getString("entity_id"),
                rs.getString("message_type"),
                rs.getString("topic"),
                rs.getInt("kafka_partition"),
                rs.getLong("kafka_offset"),
                rs.getObject("kafka_timestamp", OffsetDateTime.class).toInstant(),
                rs.getObject("recorded_at", OffsetDateTime.class).toInstant(),
                rs.getString("kafka_key"),
                value,
                headers.isEmpty() ? null : headers);
    }

    /** The narrowed payload: a JSON object of the picked keys present, or the raw value when it is no JSON object. */
    private static String value(ResultSet rs, List<String> keys, boolean hasPicks) throws SQLException {
        if (!rs.getBoolean("v_obj")) return encode(rs.getBytes("kafka_value"));
        StringBuilder obj = new StringBuilder("{");
        if (hasPicks) {
            Array arr = rs.getArray("v_picks");
            Object[] picked = (Object[]) arr.getArray();
            for (int i = 0; i < keys.size(); i++) {
                Object v = picked[i];
                if (v == null) continue;
                if (obj.length() > 1) obj.append(',');
                obj.append(JSON.writeValueAsString(keys.get(i))).append(':').append(v);
            }
        }
        return encode(obj.append('}').toString().getBytes(StandardCharsets.UTF_8));
    }

    private static String encode(byte[] bytes) {
        return bytes == null ? null : Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** {@code $."key"}, with {@code "} and {@code \} escaped. */
    private static String jsonPath(String key) {
        return "$.\"" + key.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    /** {@code messageTypes} null/empty = all; the window {@code [from, to]} on {@code kafka_timestamp}, inclusive. */
    private static void appendWindow(StringBuilder sql, List<Object> binds, LoadOptions o) {
        List<String> types = o.messageTypes();
        if (types != null && !types.isEmpty()) {
            sql.append(" AND message_type IN (")
                    .append(String.join(", ", Collections.nCopies(types.size(), "?"))).append(')');
            binds.addAll(types);
        }
        if (o.from() != null) {
            sql.append(" AND kafka_timestamp >= ?");
            binds.add(OffsetDateTime.ofInstant(o.from(), ZoneOffset.UTC));
        }
        if (o.to() != null) {
            sql.append(" AND kafka_timestamp <= ?");
            binds.add(OffsetDateTime.ofInstant(o.to(), ZoneOffset.UTC));
        }
    }

    private static String table(String entityType) {
        if (entityType == null || !entityType.matches("[a-z][a-z0-9_]*")) {
            throw ValidationException.field("entityType", "must match [a-z][a-z0-9_]* (got '%s')".formatted(entityType));
        }
        return "lake.main.entity_" + entityType;
    }

    private static boolean isMissingTable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String m = String.valueOf(t.getMessage());
            if (m.contains("does not exist") && m.contains("Table")) return true;
        }
        return false;
    }
}
