///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.duckdb:duckdb_jdbc:2.0.1.0
//JAVA 25

import java.sql.*;

/** Spike: attaches the telemetry lake over Quack and dumps what arrived. */
public class QuackClient {
    public static void main(String[] args) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = c.createStatement()) {
            st.execute("INSTALL quack");
            st.execute("LOAD quack");
            String[] attachForms = {
                    "ATTACH 'quack:localhost:9494' AS tel (TOKEN 'spike-token')",
                    "ATTACH 'quack:localhost:9494' AS tel (TYPE quack, TOKEN 'spike-token')",
                    "CREATE SECRET (TYPE quack, TOKEN 'spike-token'); ATTACH 'quack:localhost:9494' AS tel",
            };
            boolean attached = false;
            for (String form : attachForms) {
                try {
                    for (String part : form.split(";")) st.execute(part.trim());
                    System.out.println("ATTACH OK: " + form);
                    attached = true;
                    break;
                } catch (SQLException e) {
                    System.out.println("ATTACH FAILED: " + form + " -> " + e.getMessage());
                }
            }
            if (!attached) return;
            dump(c, "SELECT table_catalog, table_schema, table_name FROM information_schema.tables WHERE table_catalog = 'tel' OR table_catalog = 'tlake' ORDER BY 1");
            dump(c, "DESCRIBE tel.tlake.main.otlp_traces");
            dump(c, "SELECT trace_id, span_id, parent_span_id, service_name, name, span_attributes FROM tel.tlake.main.otlp_traces ORDER BY start_time_unix_nano");
            dump(c, "SELECT * FROM tel.tlake.main.otlp_metrics_sum LIMIT 5");
            dump(c, "DESCRIBE tel.tlake.main.otlp_logs"); // Q4
            dump(c, "FROM quack_query('quack:localhost:9494', $$ SELECT count(*) AS spans FROM tlake.otlp_traces $$, token := 'spike-token', disable_ssl := true)");
        }
    }

    private static void dump(Connection c, String sql) {
        System.out.println("> " + sql);
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                StringBuilder row = new StringBuilder("  ");
                for (int i = 1; i <= md.getColumnCount(); i++) row.append(md.getColumnName(i)).append('=').append(rs.getString(i)).append(" | ");
                System.out.println(row);
            }
        } catch (SQLException e) {
            System.out.println("  FAILED: " + e.getMessage());
        }
    }
}
