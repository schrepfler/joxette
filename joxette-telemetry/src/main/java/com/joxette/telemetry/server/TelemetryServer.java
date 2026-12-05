package com.joxette.telemetry.server;

import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * One DuckDB process that owns the telemetry DuckLake ({@value #CATALOG}) and runs
 * two listeners on it: the {@code otlp} extension's OTLP/HTTP receiver (ingest) and a
 * Quack server (reads). See docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md.
 */
public final class TelemetryServer implements AutoCloseable {

    public static final String CATALOG = "tlake";
    private static final Logger log = LoggerFactory.getLogger(TelemetryServer.class);

    private final TelemetrySettings settings;
    private final DuckDBConnection conn;
    private volatile boolean running;
    private boolean ingestStopped;

    private TelemetryServer(TelemetrySettings settings, DuckDBConnection conn) {
        this.settings = settings;
        this.conn = conn;
    }

    public static TelemetryServer start(TelemetrySettings settings) throws SQLException {
        DuckDBConnection conn = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        TelemetryServer server = new TelemetryServer(settings, conn);
        try {
            server.bootstrap();
        } catch (SQLException | RuntimeException e) {
            server.close();
            throw e;
        }
        return server;
    }

    private void bootstrap() throws SQLException {
        List<String> sql = new ArrayList<>();
        sql.add("SET TimeZone = 'UTC'");
        settings.extensionDirectory().ifPresent(d -> sql.add("SET extension_directory = '" + quote(d) + "'"));
        sql.addAll(List.of("INSTALL ducklake", "LOAD ducklake",
                "INSTALL httpfs", "LOAD httpfs",
                "INSTALL quack", "LOAD quack",
                "INSTALL otlp FROM community", "LOAD otlp"));
        settings.s3().ifPresent(s3 -> sql.add(
                "CREATE OR REPLACE SECRET telemetry_s3 (TYPE S3, KEY_ID '" + quote(s3.accessKey())
                        + "', SECRET '" + quote(s3.secretKey()) + "', REGION '" + quote(s3.region())
                        + "', ENDPOINT '" + quote(s3.endpoint().replaceFirst("https?://", ""))
                        + "', USE_SSL " + s3.endpoint().startsWith("https://") + ", URL_STYLE 'path')"));
        sql.add("ATTACH 'ducklake:" + quote(settings.catalogPath()) + "' AS " + CATALOG
                + " (DATA_PATH '" + quote(settings.dataPath()) + "')");
        for (String s : sql) execute(s);

        query("SELECT listen_url FROM otlp_serve('" + quote(settings.otlpListen()) + "', token := '"
                + quote(settings.ingestToken()) + "', catalog := '" + CATALOG + "'"
                + otherHostname(settings.otlpListen()) + ")");
        query("SELECT * FROM quack_serve('" + quote(settings.quackListen()) + "', token := '"
                + quote(settings.queryToken()) + "', disable_ssl := true"
                + otherHostname(settings.quackListen()) + ")");
        running = true;
        log.info("Telemetry server started: {}", settings);
    }

    /** New connection to the same DuckDB instance (same attached lake, same secrets). */
    public DuckDBConnection duplicateConnection() throws SQLException {
        return (DuckDBConnection) conn.duplicate();
    }

    /** Seals buffered OTLP data into the lake now instead of waiting for the seal window. */
    public void flush() throws SQLException {
        query("SELECT * FROM otlp_flush('" + quote(settings.otlpListen()) + "')");
    }

    public boolean isRunning() {
        return running;
    }

    /**
     * Stops the OTLP receiver and commits buffered data. Idempotent. Housekeeping uses its
     * own duplicated connection, so this does not wait for it.
     */
    public synchronized void stopIngest() {
        if (ingestStopped) return;
        ingestStopped = true;
        running = false;
        tryRun("SELECT * FROM otlp_stop()");
    }

    @Override
    public void close() {
        stopIngest();
        tryRun("SELECT * FROM quack_stop('" + quote(settings.quackListen()) + "')");
        try {
            conn.close();
        } catch (SQLException e) {
            log.warn("Closing telemetry DuckDB connection failed", e);
        }
    }

    private void tryRun(String sql) {
        try {
            query(sql);
        } catch (SQLException | RuntimeException e) {
            log.warn("Telemetry shutdown step failed: {}: {}", sql, e.getMessage());
        }
    }

    private void execute(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private void query(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) { /* drain */ }
        }
    }

    private static String otherHostname(String listenUri) {
        return TelemetrySettings.needsOtherHostname(listenUri) ? ", allow_other_hostname := true" : "";
    }

    private static String quote(String s) {
        return s.replace("'", "''");
    }

    Connection connectionForTests() {
        return conn;
    }
}
