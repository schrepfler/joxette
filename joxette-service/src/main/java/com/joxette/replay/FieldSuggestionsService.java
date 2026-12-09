package com.joxette.replay;

import com.joxette.db.SchemaManager;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.timeline.JsonFieldSampler;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamLimits;
import com.joxette.timeline.StreamQueryExecutor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import org.jooq.DSLContext;
import org.jooq.Record;
import org.jooq.Result;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Samples the last N messages from a cassette table and extracts JSON field
 * paths from the message value ({@code TRY(decode(kafka_value))}), never from {@code metadata}, which
 * holds the metadata index.
 *
 * <h2>Field path extraction</h2>
 * The newest N values are read on a per-query {@code duplicate()} through {@link StreamQueryExecutor}
 * (timeout, never the shared connection; a timeout is a 503) and walked in Java, producing paths like
 * {@code $.value.address.city}. Only keys usable as a {@link StreamLimits#JSON_PATH} step are suggested (at most {@value MAX_DEPTH} steps, within the index limit).
 *
 * <h2>Message type extraction</h2>
 * Queries {@code DISTINCT message_type} to return the event-type vocabulary
 * used in SOL MATCH patterns.
 */
@Service
public class FieldSuggestionsService {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final Logger log = LoggerFactory.getLogger(FieldSuggestionsService.class);

    private static final List<String> ENVELOPE_FIELDS = List.of(
            "$.headers", "$.key", "$.offset", "$.partition", "$.timestamp", "$.topic");

    /** The sampled text: the value as UTF-8 when at most 256 KiB, like /timeline/fields. Never the metadata column. */
    static final String VALUE_SAMPLE = "CASE WHEN octet_length(kafka_value) <= " + StreamLimits.MAX_FIELDS_VALUE_BYTES
            + " THEN TRY(decode(kafka_value)) END";

    /** Maximum JSON nesting depth to traverse (avoids exponential expansion). */
    private static final int MAX_DEPTH = 4;

    private final DSLContext dsl;
    private final Connection duckDB;

    private final StreamQueryExecutor executor;

    @Autowired
    public FieldSuggestionsService(DSLContext dsl, Connection duckDB,
                                   @Qualifier("streamQueryExecutor") StreamQueryExecutor executor) {
        this.dsl = dsl;
        this.duckDB = duckDB;
        this.executor = executor;
    }

    // -------------------------------------------------------------------------
    // Field path extraction
    // -------------------------------------------------------------------------

    public List<String> forTopic(String topic, int limit) {
        return extractFields("lake.main.general_" + TopicReplayService.normalizeTopicName(topic), checkLimit(limit));
    }

    public List<String> forEntityType(String entityType, int limit) {
        return extractFields("lake.main.entity_" + SchemaManager.normalize(entityType), checkLimit(limit));
    }

    // -------------------------------------------------------------------------
    // Message type extraction (for SOL MATCH autocompletion)
    // -------------------------------------------------------------------------

    public List<String> messageTypesForTopic(String topic, int limit) {
        String table = "lake.main.general_" + TopicReplayService.normalizeTopicName(topic);
        return extractMessageTypes(table, limit);
    }

    public List<String> messageTypesForEntityType(String entityType, int limit) {
        String table = "lake.main.entity_" + SchemaManager.normalize(entityType);
        return extractMessageTypes(table, limit);
    }

    // -------------------------------------------------------------------------
    // Internal helpers
    // -------------------------------------------------------------------------

    /**
     * The newest {@code limit} values as text (NULL when not UTF-8 or over the size cap). The inner query takes the
     * top N rows by position, so the decode only touches those rows.
     */
    private static SqlQuery sample(String qualifiedTable, int limit) {
        return new SqlQuery("SELECT " + VALUE_SAMPLE + " AS v FROM (SELECT kafka_value FROM " + qualifiedTable
                + " WHERE kafka_value IS NOT NULL ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset"
                + " LIMIT CAST(? AS INTEGER))", List.of(limit));
    }

    /**
     * Walks the sampled JSON objects in Java up to {@value MAX_DEPTH} levels, giving paths like
     * {@code $.value.address.city}. Keys that are not a valid {@link StreamLimits#SEGMENT} are skipped (with their subtree), and the
     * total is capped at {@link JsonFieldSampler#MAX_PATHS}.
     */
    private List<String> extractFields(String qualifiedTable, int limit) {
        var paths = new TreeSet<String>();
        List<String> values;
        try {
            values = executor.query(sample(qualifiedTable, limit), rs -> {
                var out = new ArrayList<String>();
                while (rs.next()) {
                    String v = rs.getString(1);
                    if (v != null) out.add(v);
                }
                return out;
            });
        } catch (UpstreamUnavailableException e) {
            if (isMissingTable(e)) {
                values = List.of();
            } else {
                throw e;
            }
        }
        for (String v : values) {
            if (paths.size() >= JsonFieldSampler.MAX_PATHS) break;
            try {
                JsonNode root = MAPPER.readTree(v);
                if (root != null && root.isObject()) walk(root, "$.value", 1, paths);
            } catch (RuntimeException e) {
                // not JSON: contributes nothing
            }
        }
        var result = new ArrayList<>(paths);
        result.addAll(ENVELOPE_FIELDS);
        return result.stream().sorted().collect(Collectors.toList());
    }

    private static void walk(JsonNode obj, String prefix, int depth, TreeSet<String> out) {
        for (var entry : obj.properties()) {
            if (out.size() >= JsonFieldSampler.MAX_PATHS) return;
            String key = entry.getKey();
            if (!StreamLimits.SEGMENT.matcher(key).matches()) continue;
            JsonNode child = entry.getValue();
            String path = prefix + "." + key;
            if (child.isObject()) {
                if (depth < MAX_DEPTH) walk(child, path, depth + 1, out);
            } else {
                out.add(path);
            }
        }
    }

    private static boolean isMissingTable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String m = t.getMessage();
            if (m != null && m.contains("does not exist")) return true;
        }
        return false;
    }

    private static int checkLimit(int limit) {
        if (limit < 1 || limit > StreamLimits.MAX_FIELDS_SAMPLE) {
            throw ValidationException.field("limit", "must be between 1 and " + StreamLimits.MAX_FIELDS_SAMPLE);
        }
        return limit;
    }

    private List<String> extractMessageTypes(String qualifiedTable, int limit) {
        var types = new TreeSet<String>();
        try {
            String sql = String.format("""
                    SELECT DISTINCT message_type
                    FROM %s
                    WHERE message_type IS NOT NULL
                    ORDER BY message_type
                    LIMIT %d
                    """, qualifiedTable, limit);
            Result<Record> rows;
            synchronized (duckDB) {
                rows = dsl.fetch(sql);
            }
            for (var row : rows) {
                String t = row.get("message_type", String.class);
                if (t != null && !t.isBlank()) types.add(t);
            }
        } catch (Exception e) {
            log.debug("Message type extraction skipped for {}: {}", qualifiedTable, e.getMessage());
        }
        return new ArrayList<>(types);
    }
}
