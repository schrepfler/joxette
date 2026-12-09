package com.joxette.recording;

import org.slf4j.Logger;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * How the cassette writers put the metadata index into a table's {@code metadata} column (spec 5.6). A {@code VARIANT}
 * column gets {@code from_json(md, '<schema>')::VARIANT} (typed members, so they shred and get stats; never
 * {@code ?::VARIANT}, which stores a VARCHAR scalar), a {@code JSON} column (a table created by an earlier probe
 * fallback) gets {@code md::JSON}, anything else keeps the {@code NULL} literal. {@code md} is the bound JSON text of
 * each row: the writers insert {@code SELECT …, <expression>, … FROM (VALUES (…, ?, …), …) AS v(…, md, …)}, so the
 * expression and its schema literal appear once per statement rather than once per row (a 10k-row batch with a
 * per-row {@code from_json(?, '<schema>')} measured 2.5x–3.2x the unindexed write time; once per statement ~1.5x).
 */
enum MetadataColumn {
    VARIANT, JSON, OTHER;

    private static final long WARN_INTERVAL_NANOS = Duration.ofMinutes(10).toNanos();

    /** The metadata expression over the VALUES column {@code md}, or the {@code NULL} literal (nothing to bind). */
    static String slotSql(MetadataColumn column, String schema) {
        if (column == null || schema == null) return "NULL";
        return switch (column) {
            case VARIANT -> "from_json(md, " + CassetteBatchWriter.varcharLiteral(schema) + ")::VARIANT";
            case JSON -> "md::JSON";
            case OTHER -> "NULL";
        };
    }

    /** The type of {@code lake.main.<table>.metadata}; null when the table is not visible (yet). */
    static MetadataColumn of(Connection conn, String table) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT data_type FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ? AND column_name = 'metadata'")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                String type = rs.getString(1);
                return "VARIANT".equalsIgnoreCase(type) ? VARIANT : "JSON".equalsIgnoreCase(type) ? JSON : OTHER;
            }
        }
    }

    /** WARNs at most once per {@code key} per 10 minutes; {@code lastWarn} is the caller's own map. */
    static void warnRateLimited(Logger log, Map<String, Long> lastWarn, String key, String format, Object... args) {
        long now = System.nanoTime();
        boolean[] due = {false};
        lastWarn.compute(key, (k, last) -> {
            if (last == null || now - last >= WARN_INTERVAL_NANOS) {
                due[0] = true;
                return now;
            }
            return last;
        });
        if (due[0]) log.warn(format + " (at most one warning per table per 10 minutes)", args);
    }

    static Map<String, Long> newWarnMap() {
        return new ConcurrentHashMap<>();
    }
}
