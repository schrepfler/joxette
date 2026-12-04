package com.joxette.telemetry.server.support;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

public final class TelemetryClient implements AutoCloseable {
    private final Connection conn;

    private TelemetryClient(Connection conn) { this.conn = conn; }

    /** @param hostPort e.g. {@code localhost:19494} */
    public static TelemetryClient open(String hostPort, String token) throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:duckdb:");
        for (String sql : List.of("INSTALL quack", "LOAD quack",
                "ATTACH 'quack:" + hostPort + "' AS tel (TOKEN '" + token + "')")) {
            try (Statement st = c.createStatement()) { st.execute(sql); }
        }
        return new TelemetryClient(c);
    }

    public long count(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    public List<String> strings(String sql) throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) out.add(rs.getString(1));
        }
        return out;
    }

    @Override
    public void close() throws SQLException { conn.close(); }
}
