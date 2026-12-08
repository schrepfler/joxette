package com.joxette.management;

import com.joxette.cluster.ClusterEventListener;
import com.joxette.cluster.CompactionNodeAvailability;
import com.joxette.cluster.InstanceRegistry;
import com.joxette.config.BrokerConnectionFactory;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@code GET /health} reports this node's effective roles and whether a compaction node is
 * available; a missing compaction node never makes the node unhealthy.
 */
class HealthControllerRolesTest {

    private Connection duckDB;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
    }

    @AfterEach
    void tearDown() throws Exception {
        duckDB.close();
    }

    @ParameterizedTest(name = "{0} roles={1}, other member has compaction={2}")
    @CsvSource({
            "CATALOG,          '',                      false, 'compaction,entity-router,recorder,replay', true",
            "CATALOG,          'recorder,entity-router', false, 'entity-router,recorder',                   false",
            "PEKKO_MANAGEMENT, replay,                  true,  replay,                                     true",
            "PEKKO_MANAGEMENT, replay,                  false, replay,                                     false",
            // catalog mode: another live instance with the role counts (cluster-level flag)
            "CATALOG,          replay,                  true,  replay,                                     true"
    })
    void reportsRolesAndCompactionNodeAvailability(JoxetteProperties.ClusteringMode mode, String roles,
                                                   boolean otherHasCompaction, String expectedRoles,
                                                   boolean expectedAvailable) {
        JoxetteProperties props = new JoxetteProperties();
        props.getClustering().setMode(mode);
        props.setRoles(roles.isEmpty() ? List.of() : Arrays.asList(roles.split(",")));
        CompactionNodeAvailability availability = new CompactionNodeAvailability(props);
        availability.onMembership(otherHasCompaction
                ? List.of(new ClusterEventListener.MemberView("self", "up", true, props.effectiveRoles()),
                          new ClusterEventListener.MemberView("other", "up", true, Set.of("compaction")))
                : List.of(new ClusterEventListener.MemberView("self", "up", true, props.effectiveRoles())));

        if (mode == JoxetteProperties.ClusteringMode.CATALOG) {
            availability.onRegistry(otherHasCompaction
                    ? List.of(new com.joxette.cluster.InstanceRecord("other:1", true, true, "QUACK",
                            java.time.Instant.EPOCH, java.time.Instant.EPOCH, Map.of(), "alive", List.of("compaction")))
                    : List.of());
        }

        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.listRunning()).thenReturn(Map.of());
        InstanceRegistry instanceRegistry = mock(InstanceRegistry.class);
        when(instanceRegistry.listAll()).thenReturn(List.of());
        when(instanceRegistry.getInstanceId()).thenReturn("test-instance");
        BackgroundTaskRegistry taskRegistry = new BackgroundTaskRegistry();
        taskRegistry.start();

        HealthController controller = new HealthController(
                coordinator, props, mock(BrokerConnectionFactory.class), duckDB,
                new PrometheusMeterRegistry(PrometheusConfig.DEFAULT), instanceRegistry, taskRegistry,
                new JoxetteMetrics(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT)), availability);

        HealthController.HealthStatus status = controller.health();

        assertThat(status.status()).isEqualTo("UP");
        assertThat(status.roles()).containsExactly(expectedRoles.split(","));
        assertThat(status.compactionNodeAvailable()).isEqualTo(expectedAvailable);
    }
}
