package com.joxette.index;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import com.joxette.management.IdSource;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Plain-DuckDB config for the metadata index: {@code topic_indexed_fields} and the {@code metadata_index_stamps}
 * registry. Every statement runs on the shared connection inside {@code synchronized (duckDB)}.
 */
@Repository
@DependsOn("dbSchemaManager")
public class IndexConfigRepository {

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

    /** Replaces the topic's fields; ordinal = list index. Callers validate first (the API layer). */
    public void replaceFields(String topic, List<IndexedFieldConfig> fields) throws SQLException {
        ConfigTransactions.run(duckDB, () -> {
            try (PreparedStatement del = duckDB.prepareStatement("DELETE FROM topic_indexed_fields WHERE topic = ?")) {
                del.setString(1, topic);
                del.executeUpdate();
            }
            if (fields.isEmpty()) return;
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
        });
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
