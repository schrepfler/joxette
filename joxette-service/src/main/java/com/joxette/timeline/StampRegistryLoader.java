package com.joxette.timeline;

import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Loads a {@link StampRegistry.Snapshot} through the timeline's duplicate connections (never the shared monitor). Any
 * query failure (UpstreamUnavailableException, incl. timeout) propagates; {@link StampRegistry} then keeps serving its
 * last good snapshot. {@code ixStampTables} lists tables with the flat {@code ix_stamp} column;
 * {@code variantTables} lists only tables whose {@code metadata} column is VARIANT: JSON-typed tables
 * keep NULL metadata (release B), so readers must never use the index there.
 */
public final class StampRegistryLoader implements StampRegistry.Loader {

    private static final Logger log = LoggerFactory.getLogger(StampRegistryLoader.class);

    private final StreamQueryExecutor executor;

    public StampRegistryLoader(StreamQueryExecutor executor) {
        this.executor = executor;
    }

    /** Detached from the calling request's cancel token: the snapshot serves every request (see {@link TimelineRequests#detached}). */
    @Override
    public StampRegistry.Snapshot load() {
        return TimelineRequests.detached(this::loadNow);
    }

    private StampRegistry.Snapshot loadNow() {
        Map<String, TopicIndexPlan.CanonicalConfig> byStamp = new HashMap<>();
        Map<String, List<String>> byTopic = new LinkedHashMap<>();
        executor.query(new SqlQuery("SELECT stamp, topic, CAST(config AS VARCHAR) AS config FROM metadata_index_stamps"
                + " ORDER BY topic, first_used_at DESC, stamp", List.of()), rs -> {
            while (rs.next()) {
                String stamp = rs.getString("stamp");
                TopicIndexPlan.CanonicalConfig config;
                try {
                    config = TopicIndexPlan.parseCanonical(rs.getString("config"));
                } catch (RuntimeException e) {
                    // one corrupt row must not freeze the whole registry: left out, the stamp is unknown → fallback
                    log.warn("Skipping unreadable metadata index stamp {} of topic {}: {}", stamp, rs.getString("topic"),
                            e.getMessage());
                    continue;
                }
                byStamp.put(stamp, config);
                byTopic.computeIfAbsent(rs.getString("topic"), k -> new ArrayList<>()).add(stamp);
            }
            return null;
        });
        Map<String, List<IndexedFieldConfig>> fields = new LinkedHashMap<>();
        executor.query(new SqlQuery("SELECT topic, name, source, expression, type FROM topic_indexed_fields"
                + " ORDER BY topic, ordinal", List.of()), rs -> {
            while (rs.next()) {
                fields.computeIfAbsent(rs.getString("topic"), k -> new ArrayList<>()).add(new IndexedFieldConfig(
                        rs.getString("name"), IdSource.fromValue(rs.getString("source")), rs.getString("expression"),
                        IndexedFieldType.fromWire(rs.getString("type"))));
            }
            return null;
        });
        Set<String> variant = new HashSet<>();
        Set<String> ixStamp = new HashSet<>();
        executor.query(new SqlQuery("SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = 'lake'"
                + " AND schema_name = 'main' AND ((column_name = 'metadata' AND data_type = 'VARIANT')"
                + " OR column_name = '" + SchemaManager.IX_STAMP_COLUMN + "')", List.of()), rs -> {
            while (rs.next()) {
                (SchemaManager.IX_STAMP_COLUMN.equals(rs.getString(2)) ? ixStamp : variant).add(rs.getString(1));
            }
            return null;
        });
        // labels aren't hashed (spec 7.1): /timeline/matchers names ids by today's matcher table
        Map<Long, String> names = new HashMap<>();
        executor.query(new SqlQuery("SELECT id, message_type FROM entity_source_matchers WHERE message_type IS NOT NULL",
                List.of()), rs -> {
            while (rs.next()) names.put(rs.getLong("id"), rs.getString("message_type"));
            return null;
        });
        return new StampRegistry.Snapshot(byStamp, byTopic, fields, variant, names, ixStamp);
    }
}
