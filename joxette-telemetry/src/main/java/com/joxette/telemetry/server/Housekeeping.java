package com.joxette.telemetry.server;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Hourly retention and lake upkeep for the telemetry DuckLake. Runs on its own
 * duplicated connection so a slow object-store call never blocks the listeners'
 * connection. Each step is independent: a failure (for example a DuckLake
 * transaction conflict with a concurrent seal) is logged and the next run retries.
 */
public final class Housekeeping {

    private static final Logger log = LoggerFactory.getLogger(Housekeeping.class);
    private static final String MAINTENANCE = "coalesce(span_attributes->>'$.\"joxette.maintenance\"', '') = 'true'";
    private static final List<String> METRIC_TABLES = List.of(
            "otlp_metrics_gauge", "otlp_metrics_sum", "otlp_metrics_histogram", "otlp_metrics_exp_histogram");

    private final TelemetryServer server;
    private final TelemetrySettings settings;
    private volatile boolean stopping;

    public Housekeeping(TelemetryServer server, TelemetrySettings settings) {
        this.server = server;
        this.settings = settings;
    }

    /** Asks a run to stop: no further step starts once this is set; the step in flight finishes. */
    public void stop() {
        stopping = true;
    }

    public HousekeepingResult run(Instant now) {
        long start = System.nanoTime();
        Map<String, Long> deleted = new LinkedHashMap<>();
        List<String> failed = new ArrayList<>();
        String t = "tlake.main.";

        try (Connection c = server.duplicateConnection()) {
            String snapshotCutoff = cutoff(now, Duration.ofDays(1)).toString().replace('T', ' ');
            List<Runnable> steps = new ArrayList<>();
            steps.add(() -> delete(c, deleted, failed, "otlp_traces",
                    "DELETE FROM " + t + "otlp_traces WHERE start_time_unix_nano < ? AND NOT " + MAINTENANCE,
                    cutoff(now, settings.spanRetention())));
            steps.add(() -> delete(c, deleted, failed, "otlp_traces_maintenance",
                    "DELETE FROM " + t + "otlp_traces WHERE start_time_unix_nano < ? AND " + MAINTENANCE,
                    cutoff(now, settings.maintenanceSpanRetention())));
            for (String table : METRIC_TABLES) {
                steps.add(() -> delete(c, deleted, failed, table,
                        "DELETE FROM " + t + table + " WHERE time_unix_nano < ?",
                        cutoff(now, settings.metricRetention())));
            }
            steps.add(() -> delete(c, deleted, failed, "otlp_logs",
                    "DELETE FROM " + t + "otlp_logs WHERE time_unix_nano < ?",
                    cutoff(now, settings.logRetention())));
            steps.add(() -> call(c, failed, "merge_adjacent_files", "CALL ducklake_merge_adjacent_files('tlake')"));
            steps.add(() -> call(c, failed, "expire_snapshots",
                    "CALL ducklake_expire_snapshots('tlake', older_than => TIMESTAMP '" + snapshotCutoff + "')"));
            steps.add(() -> call(c, failed, "cleanup_old_files",
                    "CALL ducklake_cleanup_old_files('tlake', cleanup_all => true)"));
            for (Runnable step : steps) {
                if (stopping) {
                    log.info("Telemetry housekeeping stopping early: shutdown requested");
                    break;
                }
                step.run();
            }
        } catch (SQLException e) {
            log.warn("Telemetry housekeeping could not open a connection: {}", e.getMessage());
            failed.add("connection");
        }

        HousekeepingResult result = new HousekeepingResult(deleted, failed, Duration.ofNanos(System.nanoTime() - start));
        log.info("Telemetry housekeeping finished in {} ms: deleted={} failed={}",
                result.duration().toMillis(), result.rowsDeleted(), result.failedSteps());
        return result;
    }

    private static LocalDateTime cutoff(Instant now, Duration retention) {
        return LocalDateTime.ofInstant(now.minus(retention), ZoneOffset.UTC);
    }

    private static void delete(Connection c, Map<String, Long> deleted, List<String> failed,
                               String step, String sql, LocalDateTime cutoff) {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, cutoff);
            deleted.put(step, (long) ps.executeUpdate());
        } catch (SQLException e) {
            log.warn("Telemetry housekeeping step {} failed: {}", step, e.getMessage());
            failed.add(step);
        }
    }

    private static void call(Connection c, List<String> failed, String step, String sql) {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            log.warn("Telemetry housekeeping step {} failed: {}", step, e.getMessage());
            failed.add(step);
        }
    }
}
