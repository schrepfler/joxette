package com.joxette.reroute;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.ThresholdCompactionTrigger;
import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexConfigRepository;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.MessageRouter;
import org.duckdb.DuckDBConnection;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/** What a {@link RerouteJobRun} works with; one instance per runner. */
record RerouteServices(RerouteJobRepository jobs, MessageRouter router, ConfigRepository config,
                       IndexConfigRepository index, RulesGate gate, ChunkApply apply, KnownEntityDeltas deltas,
                       CassetteLifecycleService lifecycle, CompactionLockManager locks, DuckLakeWriteChannel channel,
                       ThresholdCompactionTrigger compaction, RerouteMetrics metrics, Connection rerouteConn,
                       JoxetteProperties.Reroute settings, Path tempDirectory) {

    static final int HTTP_TIMEOUT_SECONDS = 30;

    /**
     * The job's own {@code duplicate()} of {@code rerouteDuckDbConnection} with its {@code http_timeout}: the planner's
     * temporary tables live per connection, so two jobs ({@code max-concurrent} > 1) never share them.
     */
    Connection openJobConnection() throws SQLException {
        Connection c = ((DuckDBConnection) rerouteConn).duplicate();
        try (Statement st = c.createStatement()) {
            st.execute("SET http_timeout = " + HTTP_TIMEOUT_SECONDS);
        } catch (SQLException e) {
            c.close();
            throw e;
        }
        return c;
    }

    ReroutePlanner planner(Connection jobConn) {
        return new ReroutePlanner(jobConn, settings, tempDirectory);
    }
}
