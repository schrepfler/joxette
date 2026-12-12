package com.joxette.index;

import com.joxette.db.SchemaManager;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The scrub gate (spec 8.3): only topics with a <em>written</em> stamp ({@code metadata_index_stamps.written_from} set)
 * can have general rows whose {@code metadata} names an entity. Router reloads register a stamp for every topic with
 * entity rules or fields whatever {@code joxette.index.enabled} says, but mark it written only while the index is
 * enabled, before any batch carries it; marks and stamps are never removed, and readers ignore rows whose stamp isn't
 * registered. So a topic without a written stamp (every topic while the index has never been enabled) needs no scrub,
 * no lock on its general table and no scan of it.
 *
 * <p>Read on the connection of the transaction that scrubs, after that transaction's first lake read: a batch the lake
 * snapshot can see committed after its stamp, so the stamp is visible too.
 */
public final class IndexedTopics {

    private IndexedTopics() {
    }

    /** Topics with at least one written stamp. */
    public static Set<String> stampedTopics(Connection conn) throws SQLException {
        Set<String> topics = new LinkedHashSet<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT DISTINCT topic FROM metadata_index_stamps"
                + " WHERE written_from IS NOT NULL ORDER BY topic");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) topics.add(rs.getString(1));
        }
        return topics;
    }

    /** Whether {@code stamp} is registered with {@code written_from} set (spec 11.6: re-routed rows may carry it). */
    public static boolean stampWritten(Connection conn, String stamp) throws SQLException {
        if (stamp == null) return false;
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM metadata_index_stamps"
                + " WHERE stamp = ? AND written_from IS NOT NULL")) {
            ps.setString(1, stamp);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    /** {@code general_<normalized topic>} of every topic with a written stamp. */
    public static Set<String> stampedGeneralTables(Connection conn) throws SQLException {
        Set<String> tables = new LinkedHashSet<>();
        for (String topic : stampedTopics(conn)) tables.add("general_" + SchemaManager.normalize(topic));
        return tables;
    }
}
