package com.joxette.telemetry.read.support;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.telemetry.read.ResultSetMapper;
import com.joxette.telemetry.read.SqlQuery;
import com.joxette.telemetry.read.SqlVariables;
import com.joxette.telemetry.read.TelemetryQueryExecutor;
import org.duckdb.DuckDBConnection;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * Local in-memory DuckDB whose tables have the exact column layout the otlp extension
 * creates (see the spike and {@code DESCRIBE} of a real lake). Queries go through the same
 * {@link SqlVariables} binding as production; use table prefix {@code "main"}.
 */
public final class LocalTelemetryLake implements TelemetryQueryExecutor, AutoCloseable {

    private static final String RESOURCE_COLS = "service_name VARCHAR, service_namespace VARCHAR, "
            + "service_instance_id VARCHAR, resource_attributes VARCHAR, scope_name VARCHAR, "
            + "scope_version VARCHAR, scope_attributes VARCHAR";

    private final DuckDBConnection conn;

    private LocalTelemetryLake(DuckDBConnection conn) {
        this.conn = conn;
    }

    public static LocalTelemetryLake create() throws SQLException {
        DuckDBConnection c = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        LocalTelemetryLake lake = new LocalTelemetryLake(c);
        lake.execute("CREATE TABLE otlp_metrics_sum (time_unix_nano TIMESTAMP, start_time_unix_nano TIMESTAMP, "
                + "name VARCHAR, description VARCHAR, unit VARCHAR, int_value BIGINT, double_value DOUBLE, "
                + RESOURCE_COLS + ", metric_attributes VARCHAR, flags INTEGER, exemplars_json VARCHAR, "
                + "aggregation_temporality INTEGER, is_monotonic BOOLEAN)");
        lake.execute("CREATE TABLE otlp_metrics_gauge (time_unix_nano TIMESTAMP, start_time_unix_nano TIMESTAMP, "
                + "name VARCHAR, description VARCHAR, unit VARCHAR, int_value BIGINT, double_value DOUBLE, "
                + RESOURCE_COLS + ", metric_attributes VARCHAR, flags INTEGER, exemplars_json VARCHAR)");
        lake.execute("CREATE TABLE otlp_metrics_histogram (time_unix_nano TIMESTAMP, start_time_unix_nano TIMESTAMP, "
                + "name VARCHAR, description VARCHAR, unit VARCHAR, \"count\" BIGINT, \"sum\" DOUBLE, \"min\" DOUBLE, "
                + "\"max\" DOUBLE, bucket_counts BIGINT[], explicit_bounds DOUBLE[], " + RESOURCE_COLS
                + ", metric_attributes VARCHAR, flags INTEGER, exemplars_json VARCHAR, aggregation_temporality INTEGER)");
        lake.execute("CREATE TABLE otlp_traces (start_time_unix_nano TIMESTAMP, duration_time_unix_nano BIGINT, "
                + "trace_id VARCHAR, span_id VARCHAR, parent_span_id VARCHAR, trace_state VARCHAR, "
                + "service_name VARCHAR, service_namespace VARCHAR, service_instance_id VARCHAR, name VARCHAR, "
                + "kind INTEGER, status_code INTEGER, status_status_message VARCHAR, resource_attributes VARCHAR, "
                + "scope_name VARCHAR, scope_version VARCHAR, scope_attributes VARCHAR, span_attributes VARCHAR, "
                + "events_json VARCHAR, links_json VARCHAR, dropped_attributes_count INTEGER, "
                + "dropped_events_count INTEGER, dropped_links_count INTEGER, flags INTEGER)");
        return lake;
    }

    public void execute(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    public void sum(Instant ts, Instant start, String name, double value, String instance, String attrs,
                    boolean monotonic) throws SQLException {
        insert("INSERT INTO otlp_metrics_sum (time_unix_nano, start_time_unix_nano, name, unit, double_value, "
                        + "service_instance_id, metric_attributes, aggregation_temporality, is_monotonic) "
                        + "VALUES (?, ?, ?, '', ?, ?, ?, 2, ?)",
                ldt(ts), ldt(start), name, value, instance, attrs, monotonic);
    }

    /** Integer-valued gauge point when {@code intValue} is non-null, else a double point. */
    public void gauge(Instant ts, String name, Double doubleValue, Long intValue, String instance, String attrs)
            throws SQLException {
        insert("INSERT INTO otlp_metrics_gauge (time_unix_nano, name, unit, double_value, int_value, "
                        + "service_instance_id, metric_attributes) VALUES (?, ?, '', ?, ?, ?, ?)",
                ldt(ts), name, doubleValue, intValue, instance, attrs);
    }

    public void histogram(Instant ts, Instant start, String name, String unit, long count, double sum,
                          String instance, String attrs) throws SQLException {
        insert("INSERT INTO otlp_metrics_histogram (time_unix_nano, start_time_unix_nano, name, unit, \"count\", "
                        + "\"sum\", service_instance_id, metric_attributes, aggregation_temporality) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 2)",
                ldt(ts), ldt(start), name, unit, count, sum, instance, attrs);
    }

    public void span(String traceId, String spanId, String parentSpanId, String name, String instance,
                     Instant start, long durationNanos, int statusCode, String attrs) throws SQLException {
        insert("INSERT INTO otlp_traces (trace_id, span_id, parent_span_id, name, service_instance_id, "
                        + "start_time_unix_nano, duration_time_unix_nano, kind, status_code, "
                        + "status_status_message, span_attributes, events_json) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, '[]')",
                traceId, spanId, parentSpanId, name, instance, ldt(start), durationNanos, statusCode,
                statusCode == 2 ? "boom" : null, attrs);
    }

    @Override
    public <T> T query(SqlQuery query, ResultSetMapper<T> mapper) {
        try (Connection c = conn.duplicate()) {
            SqlVariables.bind(c, query.params());
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(query.sql())) {
                return mapper.map(rs);
            }
        } catch (SQLException e) {
            throw UpstreamUnavailableException.telemetry(e.getMessage(), e);
        }
    }

    @Override
    public void close() throws SQLException {
        conn.close();
    }

    private void insert(String sql, Object... values) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) ps.setObject(i + 1, values[i]);
            ps.execute();
        }
    }

    private static LocalDateTime ldt(Instant t) {
        return t == null ? null : LocalDateTime.ofInstant(t, ZoneOffset.UTC);
    }
}
