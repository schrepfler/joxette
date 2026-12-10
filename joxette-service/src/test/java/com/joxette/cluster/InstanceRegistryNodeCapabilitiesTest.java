package com.joxette.cluster;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.CatalogBackend;
import com.joxette.db.DuckLakeManager;
import com.joxette.erasure.NodeCapabilities;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Spec 11.7: every heartbeat re-publishes this node's {@code node_capabilities} row; startup reaps rows of gone nodes. */
class InstanceRegistryNodeCapabilitiesTest {

    Connection conn;
    InstanceRegistry registry;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckLakeManager lake = mock(DuckLakeManager.class);
        when(lake.getBackend()).thenReturn(CatalogBackend.EMBEDDED_DUCKDB);
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        JoxetteProperties props = new JoxetteProperties();
        registry = new InstanceRegistry(conn, conn, props, lake, coordinator, new ObjectMapper(),
                new CompactionNodeAvailability(props));
        registry.setNodeCapabilities(new NodeCapabilities(conn));
    }

    @AfterEach
    void tearDown() throws Exception {
        registry.deregister();
        conn.close();
    }

    long capabilityRows(String node) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM node_capabilities WHERE node = ?")) {
            ps.setString(1, node);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    @Test
    void startupReapsRowsOfGoneNodes_andEachHeartbeatRepublishesThisNodesRow() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO node_capabilities (node, capabilities, updated_at) VALUES ('gone:1', ['deletion-ledger'], now())");
        }
        registry.initialize();
        assertThat(capabilityRows("gone:1")).isZero();

        try (Statement st = conn.createStatement()) {
            st.execute("DELETE FROM node_capabilities");
        }
        registry.sendHeartbeat();
        assertThat(capabilityRows(registry.getInstanceId())).isEqualTo(1);
    }

    @Test
    void deregisteringDeletesThisNodesRow() throws Exception {
        registry.initialize();
        registry.sendHeartbeat();
        assertThat(capabilityRows(registry.getInstanceId())).isEqualTo(1);
        registry.deregister();
        assertThat(capabilityRows(registry.getInstanceId())).isZero();
    }
}
