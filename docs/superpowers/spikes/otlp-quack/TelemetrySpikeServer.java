///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.duckdb:duckdb_jdbc:2.0.1.0
//JAVA 25

import java.nio.file.*;
import java.sql.*;

/** Spike: one DuckDB process running the otlp receiver and a Quack server over its own DuckLake. */
public class TelemetrySpikeServer {
    public static void main(String[] args) throws Exception {
        Path dir = Files.createDirectories(Path.of(args.length > 0 ? args[0] : "/tmp/otlp-spike"));
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = c.createStatement()) {
            for (String sql : new String[] {
                    "INSTALL ducklake", "LOAD ducklake",
                    "INSTALL otlp FROM community", "LOAD otlp",
                    "INSTALL quack", "LOAD quack",
                    "ATTACH 'ducklake:" + dir.resolve("telemetry.ducklake") + "' AS tlake (DATA_PATH '" + dir.resolve("data") + "/')",
            }) {
                System.out.println("> " + sql);
                st.execute(sql);
            }
            run(st, "SELECT * FROM otlp_serve('otlp:localhost:4318', disable_auth := true, catalog := 'tlake')");
            run(st, "SELECT * FROM quack_serve('quack:localhost:9494', token := 'spike-token', disable_ssl := true)");
            System.out.println("READY — both servers started; sleeping. Ctrl-C to stop.");
            Thread.sleep(Long.MAX_VALUE);
        }
    }

    private static void run(Statement st, String sql) {
        System.out.println("> " + sql);
        try (ResultSet rs = st.executeQuery(sql)) {
            int cols = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder row = new StringBuilder("  ");
                for (int i = 1; i <= cols; i++) row.append(rs.getMetaData().getColumnName(i)).append('=').append(rs.getString(i)).append(' ');
                System.out.println(row);
            }
        } catch (SQLException e) {
            System.out.println("  FAILED: " + e.getMessage());
        }
    }
}
