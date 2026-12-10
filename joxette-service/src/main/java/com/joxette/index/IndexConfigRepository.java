package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.PreconditionFailedException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import com.joxette.management.IdSource;
import com.joxette.management.IfMatch;
import com.joxette.management.RuleListVersion;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Plain-DuckDB config for the metadata index: {@code topic_indexed_fields} and the {@code metadata_index_stamps}
 * registry. Every statement runs on the shared connection inside {@code synchronized (duckDB)}.
 */
@Repository
@DependsOn({"dbSchemaManager", "managementConfigRepository"})
public class IndexConfigRepository {

    private static final Logger log = LoggerFactory.getLogger(IndexConfigRepository.class);

    /** One registered stamp: the canonical config document that was hashed. */
    public record StampRow(String stamp, String topic, Instant firstUsedAt, String config) {}

    private static final JsonMapper JSON = JsonMapper.builder().build();

    protected final Connection duckDB;
    protected final JoxetteProperties properties;

    public IndexConfigRepository(Connection duckDB, JoxetteProperties properties) {
        this.duckDB = duckDB;
        this.properties = properties;
    }

    /** topic → fields in ordinal order, topics sorted. */
    public Map<String, List<IndexedFieldConfig>> listAllFields() throws SQLException {
        Map<String, List<IndexedFieldConfig>> out = new LinkedHashMap<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT topic, name, source, expression, type FROM topic_indexed_fields ORDER BY topic, ordinal")) {
                while (rs.next()) out.computeIfAbsent(rs.getString("topic"), k -> new ArrayList<>()).add(read(rs));
            }
        }
        return out;
    }

    public List<IndexedFieldConfig> listFields(String topic) throws SQLException {
        List<IndexedFieldConfig> out = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT name, source, expression, type FROM topic_indexed_fields WHERE topic = ? ORDER BY ordinal")) {
                ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) out.add(read(rs));
                }
            }
        }
        return out;
    }

    /**
     * Seeds {@code joxette.bootstrap.topics[].indexed-fields} on a topic's first start only: while it has no fields and
     * no stamp that ever carried fields (such a stamp means its index config has been live, so fields deleted since stay deleted; as with all
     * bootstrap config, the REST API is the source of truth afterwards). Each list goes through the same {@link IndexValidation}
     * the API uses, against the entity routing the topic has (stored, plus the bootstrap's own); an invalid list is
     * skipped whole with a WARN and never fails startup. Runs after {@code ConfigRepository} seeded topics and entity
     * sources and before anything (the router's first reload) reads the tables.
     */
    @PostConstruct
    public void seedFromBootstrap() {
        for (var topic : properties.getBootstrap().getTopics()) {
            if (topic.getIndexedFields() == null || topic.getIndexedFields().isEmpty()) continue;
            try {
                // fields present, or a stamp that carried fields (the topic's index config has been live): the API owns it now
                if (!listFields(topic.getTopic()).isEmpty() || hasFieldStamp(topic.getTopic())) continue;
                List<IndexedFieldConfig> fields = topic.getIndexedFields().stream()
                        .map(e -> new IndexedFieldConfig(e.getName(), IdSource.fromValue(e.getSource()),
                                "key".equalsIgnoreCase(e.getSource()) ? null : e.getExpression(), IndexedFieldType.fromWire(e.getType())))
                        .toList();
                IndexValidation.validate(fields, seedContext(topic.getTopic(), topic.getMode()));
                replaceFields(topic.getTopic(), fields);
                log.info("Bootstrap seeded {} indexed field(s) for topic '{}'", fields.size(), topic.getTopic());
            } catch (ConflictException | ValidationException | IllegalArgumentException e) {
                log.warn("Bootstrap indexed-fields for topic '{}' skipped: {}", topic.getTopic(), e.getMessage());
            } catch (Exception e) {
                log.warn("Bootstrap indexed-fields for topic '{}' skipped after an unexpected error", topic.getTopic(), e);
            }
        }
    }

    /** True when one of the topic's stamps was registered with at least one indexed field (entity-only stamps don't count). */
    private boolean hasFieldStamp(String topic) throws SQLException {
        return listStamps(topic).stream().anyMatch(st -> !TopicIndexPlan.parseCanonical(st.config()).fields().isEmpty());
    }

    /** The context the API would build ({@link IndexValidation#context}), from the stored tables plus the bootstrap YAML. */
    private IndexValidation.Context seedContext(String topic, String bootstrapMode) throws SQLException {
        Map<String, Set<String>> topicsByType = new LinkedHashMap<>();   // entity type → topics feeding it
        Map<String, String> modes = new LinkedHashMap<>();               // topic → mode
        for (var t : properties.getBootstrap().getTopics()) modes.put(t.getTopic(), t.getMode());
        for (var e : properties.getBootstrap().getEntities()) {
            for (var s : e.getSources()) topicsByType.computeIfAbsent(e.getType(), k -> new LinkedHashSet<>()).add(s.getTopic());
        }
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                try (ResultSet rs = st.executeQuery("SELECT entity_type, topic FROM entity_source_mappings")) {
                    while (rs.next()) topicsByType.computeIfAbsent(rs.getString(1), k -> new LinkedHashSet<>()).add(rs.getString(2));
                }
                try (ResultSet rs = st.executeQuery("SELECT topic, mode FROM topic_configs")) {
                    while (rs.next()) modes.put(rs.getString(1), rs.getString(2));
                }
            }
        }
        modes.putIfAbsent(topic, bootstrapMode);
        Set<String> types = new LinkedHashSet<>();
        Map<String, List<IndexedFieldConfig>> siblings = new LinkedHashMap<>();
        if (writesEntities(modes.get(topic))) {
            for (var entry : topicsByType.entrySet()) {
                if (!entry.getValue().contains(topic)) continue;
                types.add(entry.getKey());
                for (String other : entry.getValue()) {
                    if (!other.equals(topic) && !siblings.containsKey(other) && writesEntities(modes.get(other))) {
                        siblings.put(other, listFields(other));
                    }
                }
            }
        }
        List<String> history = listStamps(topic).stream().map(StampRow::config).toList();
        return new IndexValidation.Context(listFields(topic), history, types, siblings,
                properties.getIndex().getMaxFieldsPerTopic(), properties.getIndex().getMaxMembers());
    }

    private static boolean writesEntities(String mode) {
        return "entity_only".equals(mode) || "both".equals(mode);
    }

    /** A topic's stored fields with their list version (spec 5.6). */
    public record VersionedFields(String version, List<IndexedFieldConfig> fields) {}

    /** The topic's stored fields and their version, read in one critical section on the shared connection. */
    public VersionedFields versionedFields(String topic) throws SQLException {
        synchronized (duckDB) {
            List<IndexedFieldConfig> fields = listFields(topic);
            return new VersionedFields(RuleListVersion.indexedFields(fields), fields);
        }
    }

    /**
     * Throws 412 naming {@code currentVersion} unless {@code ifMatch} (the raw {@code If-Match} value) is unconditional
     * or matches the stored list's version.
     */
    public void requireVersion(String topic, String ifMatch) throws SQLException {
        if (IfMatch.tags(ifMatch) == null) return;
        String current = versionedFields(topic).version();
        if (!IfMatch.matches(ifMatch, current)) {
            throw PreconditionFailedException.listChanged(describe(topic), String.join(", ", IfMatch.tags(ifMatch)), current);
        }
    }

    private static String describe(String topic) {
        return "indexed fields of topic '" + topic + "'";
    }

    /** Replaces the topic's fields; ordinal = list index. Callers validate first (the API layer). */
    public void replaceFields(String topic, List<IndexedFieldConfig> fields) throws SQLException {
        replaceFields(topic, fields, null);
    }

    /**
     * As {@link #replaceFields(String, List)}, conditional on {@code ifMatch}, the raw {@code If-Match} value (a bare
     * version is accepted too; null, blank or {@code *}: unconditional; see {@link IfMatch}). The read, the version
     * check, the rewrite and the re-read the returned version is computed from run in ONE transaction on this
     * repository's connection. A version mismatch is a 412 naming {@code currentVersion}; losing to a concurrent
     * transaction on another connection (write-write conflict, or a constraint violation when both started from the same
     * list) is a 412 with {@code reason: "concurrent-write"} and no {@code currentVersion}. Either way nothing changes.
     */
    public VersionedFields replaceFields(String topic, List<IndexedFieldConfig> fields, String ifMatch) throws SQLException {
        boolean conditional = IfMatch.tags(ifMatch) != null;
        synchronized (duckDB) {
            VersionedFields[] after = new VersionedFields[1];
            try {
                ConfigTransactions.run(duckDB, () -> {
                    requireVersion(topic, ifMatch);
                    try (PreparedStatement del = duckDB.prepareStatement("DELETE FROM topic_indexed_fields WHERE topic = ?")) {
                        del.setString(1, topic);
                        del.executeUpdate();
                    }
                    if (!fields.isEmpty()) {
                        try (PreparedStatement ins = duckDB.prepareStatement("""
                                INSERT INTO topic_indexed_fields (topic, name, ordinal, source, expression, type)
                                VALUES (?, ?, ?, ?, ?, ?)""")) {
                            for (int i = 0; i < fields.size(); i++) {
                                IndexedFieldConfig f = fields.get(i);
                                ins.setString(1, topic);
                                ins.setString(2, f.name());
                                ins.setInt(3, i);
                                ins.setString(4, f.source().getValue());
                                ins.setString(5, f.source() == IdSource.KEY ? null : f.expression());
                                ins.setString(6, f.type().wire());
                                ins.addBatch();
                            }
                            ins.executeBatch();
                        }
                    }
                    after[0] = versionedFields(topic);   // the re-read, inside the same transaction
                });
            } catch (SQLException e) {
                if (conditional && ConfigTransactions.lostRace(e)) {
                    PreconditionFailedException lost = PreconditionFailedException.concurrentWrite(describe(topic));
                    lost.initCause(e);
                    throw lost;
                }
                throw e;
            }
            return after[0];
        }
    }

    /**
     * Registers {@code stamp} for {@code topic} unless it exists. A stamp that exists with a different config document
     * is a hash collision: it fails loudly (the caller keeps its previous routing snapshot) rather than aliasing.
     */
    public void registerStamp(String stamp, String topic, String canonicalConfig) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO metadata_index_stamps (stamp, topic, config, first_used_at)
                    VALUES (?, ?, CAST(? AS JSON), now()) ON CONFLICT DO NOTHING""")) {
                ps.setString(1, stamp);
                ps.setString(2, topic);
                ps.setString(3, canonicalConfig);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT topic, CAST(config AS VARCHAR) AS config FROM metadata_index_stamps WHERE stamp = ?")) {
                ps.setString(1, stamp);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) throw new SQLException("metadata index stamp " + stamp + " was not registered");
                    if (!topic.equals(rs.getString("topic")) || !sameDocument(rs.getString("config"), canonicalConfig)) {
                        throw new SQLException("metadata index stamp collision: " + stamp + " is already registered for a "
                                + "different config (topic '" + rs.getString("topic") + "')");
                    }
                }
            }
        }
    }

    /**
     * Marks a registered stamp as written by the index ({@code written_from = now()} unless already set): called by a
     * router reload while {@code joxette.index.enabled}, before any batch carries the stamp. Only marked stamps make a
     * topic one the scrubs consider ({@link IndexedTopics}).
     */
    public void markStampWritten(String stamp) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "UPDATE metadata_index_stamps SET written_from = now() WHERE stamp = ? AND written_from IS NULL")) {
                ps.setString(1, stamp);
                ps.executeUpdate();
            }
        }
    }

    /** The topic's stamps, newest first. */
    public List<StampRow> listStamps(String topic) throws SQLException {
        return stamps("SELECT stamp, topic, first_used_at, CAST(config AS VARCHAR) AS config FROM metadata_index_stamps"
                + " WHERE topic = ? ORDER BY first_used_at DESC, stamp", topic);
    }

    public List<StampRow> listAllStamps() throws SQLException {
        return stamps("SELECT stamp, topic, first_used_at, CAST(config AS VARCHAR) AS config FROM metadata_index_stamps"
                + " ORDER BY topic, first_used_at DESC, stamp", null);
    }

    private List<StampRow> stamps(String sql, String topic) throws SQLException {
        List<StampRow> out = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                if (topic != null) ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new StampRow(rs.getString("stamp"), rs.getString("topic"),
                                rs.getTimestamp("first_used_at").toInstant(), rs.getString("config")));
                    }
                }
            }
        }
        return out;
    }

    private static boolean sameDocument(String a, String b) {
        JsonNode x = JSON.readTree(a);
        JsonNode y = JSON.readTree(b);
        return x.equals(y);
    }

    private static IndexedFieldConfig read(ResultSet rs) throws SQLException {
        return new IndexedFieldConfig(rs.getString("name"), IdSource.fromValue(rs.getString("source")),
                rs.getString("expression"), IndexedFieldType.fromWire(rs.getString("type")));
    }
}
