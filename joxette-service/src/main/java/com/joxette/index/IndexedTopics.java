package com.joxette.index;

import com.joxette.db.SchemaManager;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The scrub gate (spec 8.3): only topics with a row in {@code metadata_index_stamps} can have general rows whose
 * {@code metadata} names an entity. A stamp is registered before any row carries it, stamps are never deleted, and
 * readers ignore rows whose stamp isn't registered; so a topic without a stamp (every topic while the index has never
 * been enabled) needs no scrub, no lock on its general table and no scan of it.
 *
 * <p>Read on the connection of the transaction that scrubs, after that transaction's first lake read: a batch the lake
 * snapshot can see committed after its stamp, so the stamp is visible too.
 */
public final class IndexedTopics {

    private IndexedTopics() {
    }

    /** Topics with at least one registered stamp. */
    public static Set<String> stampedTopics(Connection conn) throws SQLException {
        Set<String> topics = new LinkedHashSet<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT DISTINCT topic FROM metadata_index_stamps ORDER BY topic");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) topics.add(rs.getString(1));
        }
        return topics;
    }

    /** {@code general_<normalized topic>} of every stamped topic. */
    public static Set<String> stampedGeneralTables(Connection conn) throws SQLException {
        Set<String> tables = new LinkedHashSet<>();
        for (String topic : stampedTopics(conn)) tables.add("general_" + SchemaManager.normalize(topic));
        return tables;
    }
}
