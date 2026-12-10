package com.joxette.erasure;

import com.joxette.cluster.InstanceRegistry;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * Spec 11.7: this node's row in {@code node_capabilities}, written at startup and with each heartbeat
 * ({@link InstanceRegistry}). P1 only writes it; {@code complete_from} is computed later (P3).
 */
@Component
@DependsOn("dbSchemaManager")
public class NodeCapabilities {

    private static final Logger log = LoggerFactory.getLogger(NodeCapabilities.class);

    public static final String DELETION_LEDGER = "deletion-ledger";

    private final Connection duckDB;
    private final String node;
    private final List<String> capabilities;

    @Autowired
    public NodeCapabilities(Connection duckDB) {
        this(duckDB, InstanceRegistry.localInstanceId(), List.of(DELETION_LEDGER));
    }

    NodeCapabilities(Connection duckDB, String node, List<String> capabilities) {
        this.duckDB = duckDB;
        this.node = node;
        this.capabilities = List.copyOf(capabilities);
    }

    public List<String> capabilities() {
        return capabilities;
    }

    @PostConstruct
    public void publish() {
        String joined = String.join(",", capabilities);   // capability names never contain commas
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO node_capabilities (node, capabilities, updated_at) "
                    + "VALUES (?, string_split(CAST(? AS VARCHAR), ','), now()) ON CONFLICT (node) DO UPDATE SET "
                    + "capabilities = excluded.capabilities, updated_at = excluded.updated_at")) {
                ps.setString(1, node);
                ps.setString(2, joined);
                ps.executeUpdate();
            } catch (SQLException e) {
                log.warn("Could not write node_capabilities for {}: {}", node, e.getMessage());
            }
        }
    }

    /**
     * Deletes the rows of nodes that no longer have a {@code joxette_instances} row (instance ids are {@code hostname:pid},
     * so each restart writes a new row). The caller's own node is kept: its registry row may be re-inserted later.
     */
    public static int reapStale(Connection conn, String selfNode) throws SQLException {
        synchronized (conn) {
            try (PreparedStatement ps = conn.prepareStatement("DELETE FROM node_capabilities WHERE node <> ? "
                    + "AND node NOT IN (SELECT instance_id FROM joxette_instances)")) {
                ps.setString(1, selfNode);
                return ps.executeUpdate();
            }
        }
    }
}
