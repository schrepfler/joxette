package com.joxette.cluster;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.CatalogBackend;
import com.joxette.db.DuckLakeManager;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The heartbeat row records the instance's effective roles, {@code compaction_enabled} means
 * "runs scheduled compaction here" (enabled and the role), and in catalog mode compaction-node
 * availability comes from the live rows.
 */
class InstanceRegistryRolesTest {

    private Connection conn;
    private InstanceRegistry registry;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.initSchema(conn);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (registry != null) registry.deregister();
        conn.close();
    }

    private CompactionNodeAvailability start(String roles, boolean compactionEnabled) {
        return start(roles, compactionEnabled, conn);
    }

    private CompactionNodeAvailability start(String roles, boolean compactionEnabled, Connection snapshotConn) {
        JoxetteProperties props = new JoxetteProperties();
        props.setRoles(Arrays.asList(roles.split(",")));
        props.getCompaction().setEnabled(compactionEnabled);
        DuckLakeManager lake = mock(DuckLakeManager.class);
        when(lake.getBackend()).thenReturn(CatalogBackend.EMBEDDED_DUCKDB);
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        CompactionNodeAvailability availability = new CompactionNodeAvailability(props);
        registry = new InstanceRegistry(conn, snapshotConn, props, lake, coordinator, new ObjectMapper(), availability);
        registry.initialize();
        return availability;
    }

    private InstanceRecord self() {
        return registry.listAll().stream()
                .filter(r -> r.instanceId().equals(registry.getInstanceId()))
                .findFirst().orElseThrow();
    }

    @ParameterizedTest(name = "roles={0}, enabled={1}")
    @CsvSource({
            "all,                     true,  'compaction,entity-router,recorder,replay', true",
            "compaction,              true,  compaction,                                 true",
            "compaction,              false, compaction,                                 false",
            "'recorder,entity-router', true,  'entity-router,recorder',                   false"
    })
    void heartbeatRowCarriesRolesAndScheduledCompaction(String roles, boolean enabled,
                                                        String expectedRoles, boolean expectedCompaction) {
        start(roles, enabled);
        assertThat(self().roles()).containsExactly(expectedRoles.split(","));
        assertThat(self().compactionEnabled()).isEqualTo(expectedCompaction);
    }

    @ParameterizedTest(name = "other instance roles={0} -> available={1}")
    @CsvSource(nullValues = "LEGACY", value = {
            "compaction,        true",
            "'recorder,replay', false",
            "LEGACY,            true"     // a row written before roles were recorded ran everything
    })
    void catalogModeAvailabilityComesFromLiveRows(String otherRoles, boolean expected) throws Exception {
        CompactionNodeAvailability availability = start("recorder", true);
        assertThat(availability.available()).isFalse();

        DuckDBTestSupport.registerLiveInstance(conn, "other:1", otherRoles);
        registry.publishRegistrySnapshot();

        assertThat(availability.available()).isEqualTo(expected);
        assertThat(availability.localNodeHasRole()).isFalse();
        List<InstanceRecord> rows = registry.listAll();
        assertThat(rows).hasSize(2);
    }

    @org.junit.jupiter.api.Test
    void failedSnapshotReadKeepsTheLastGoodSnapshot() throws Exception {
        Connection snapshotConn = ((org.duckdb.DuckDBConnection) conn).duplicate();
        DuckDBTestSupport.registerLiveInstance(conn, "cmp:1", "compaction");
        CompactionNodeAvailability availability = start("recorder", true, snapshotConn);
        assertThat(availability.available()).isTrue();

        snapshotConn.close();                  // the next read fails
        registry.publishRegistrySnapshot();

        assertThat(availability.available()).as("last good snapshot stands").isTrue();
    }
}
