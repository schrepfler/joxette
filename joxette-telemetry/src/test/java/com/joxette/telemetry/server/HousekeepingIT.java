package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class HousekeepingIT {

    static final Instant NOW = Instant.parse("2026-12-04T12:00:00Z");

    @TempDir Path dir;
    TelemetryServer server;
    TelemetrySettings settings;

    @BeforeEach
    void start() throws Exception {
        settings = TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + FreePorts.next(),
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + FreePorts.next(),
                "TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789",
                "TELEMETRY_QUERY_TOKEN", "query-token-0123456789"));
        server = TelemetryServer.start(settings);
    }

    @AfterEach
    void stop() {
        server.close();
    }

    @ParameterizedTest(name = "{0}: {1}d old kept={2}")
    @CsvSource({
            // table,                  ageDays, maintenance, kept
            "otlp_traces,               29,      false,       true",
            "otlp_traces,               31,      false,       false",
            "otlp_traces,               31,      true,        true",
            "otlp_traces,               364,     true,        true",
            "otlp_traces,               366,     true,        false",
            "otlp_metrics_sum,          89,      false,       true",
            "otlp_metrics_sum,          91,      false,       false",
            "otlp_metrics_gauge,        91,      false,       false",
            "otlp_metrics_histogram,    91,      false,       false",
            "otlp_metrics_exp_histogram,91,      false,       false",
            "otlp_logs,                 13,      false,       true",
            "otlp_logs,                 15,      false,       false",
    })
    void appliesRetentionPerTable(String table, int ageDays, boolean maintenance, boolean kept) throws Exception {
        insertRow(table, NOW.minus(ageDays, ChronoUnit.DAYS), maintenance);

        HousekeepingResult result = new Housekeeping(server, settings).run(NOW);

        assertThat(result.failedSteps()).isEmpty();
        assertThat(count(table)).isEqualTo(kept ? 1 : 0);
    }

    @Test
    void stopPreventsFurtherStepsFromStarting() throws Exception {
        insertRow("otlp_logs", NOW.minus(20, ChronoUnit.DAYS), false);
        Housekeeping housekeeping = new Housekeeping(server, settings);
        housekeeping.stop();

        HousekeepingResult result = housekeeping.run(NOW);

        assertThat(result.rowsDeleted()).isEmpty();
        assertThat(result.failedSteps()).isEmpty();
        assertThat(count("otlp_logs")).isEqualTo(1);
    }

    @Test
    void reportsRowsDeletedPerStep() throws Exception {
        insertRow("otlp_traces", NOW.minus(40, ChronoUnit.DAYS), false);
        insertRow("otlp_traces", NOW.minus(400, ChronoUnit.DAYS), true);
        insertRow("otlp_logs", NOW.minus(20, ChronoUnit.DAYS), false);

        HousekeepingResult result = new Housekeeping(server, settings).run(NOW);

        assertThat(result.succeeded()).isTrue();
        assertThat(result.rowsDeleted())
                .containsEntry("otlp_traces", 1L)
                .containsEntry("otlp_traces_maintenance", 1L)
                .containsEntry("otlp_logs", 1L)
                .containsEntry("otlp_metrics_sum", 0L);
    }

    private void insertRow(String table, Instant at, boolean maintenance) throws Exception {
        LocalDateTime ts = LocalDateTime.ofInstant(at, ZoneOffset.UTC);
        String sql = table.equals("otlp_traces")
                ? "INSERT INTO tlake.main.otlp_traces (start_time_unix_nano, trace_id, span_id, name, span_attributes) VALUES (?, 't', 's', 'x', ?)"
                : "INSERT INTO tlake.main." + table + " (time_unix_nano" + (table.startsWith("otlp_metrics") ? ", name" : "") + ") VALUES (?" + (table.startsWith("otlp_metrics") ? ", 'm'" : "") + ")";
        try (PreparedStatement ps = server.connectionForTests().prepareStatement(sql)) {
            ps.setObject(1, ts);
            if (table.equals("otlp_traces")) ps.setString(2, maintenance ? "{\"joxette.maintenance\":\"true\"}" : "{}");
            ps.executeUpdate();
        }
    }

    private long count(String table) throws Exception {
        try (Statement st = server.connectionForTests().createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM tlake.main." + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
