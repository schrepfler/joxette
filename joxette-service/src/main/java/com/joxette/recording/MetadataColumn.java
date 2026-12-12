package com.joxette.recording;

import com.joxette.db.DuckDbErrors;
import org.slf4j.Logger;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * How the cassette writers put the metadata index into a table's {@code metadata} column (spec 5.6, 9). Only a
 * {@code VARIANT} column gets it, as {@code from_json(md, '<schema>')::VARIANT} (typed members, so they shred and get
 * stats; never {@code ?::VARIANT}, which stores a VARCHAR scalar). Any other column type, including {@code JSON} (a table
 * created by an earlier probe fallback), keeps the {@code NULL} literal and its rows count as {@code none}.
 *
 * <p>{@code md} is the bound JSON text of each row: indexed statements are
 * {@code INSERT … SELECT …, <expression>, … FROM (VALUES (…, ?, …), …) AS v(…, md, …)}, so the expression and its schema
 * literal appear once per statement instead of once per row (a per-row {@code from_json(?, '<schema>')} measured 2.5x–3.2x
 * the unindexed write time). Measured from a shallow stack (MetadataIndexWriteCostTest, 10 x 10k rows), the indexed shape
 * is ~20% faster than the unindexed direct VALUES: 6.7 s with no index, 5.5 s with 3 or 10 members.
 *
 * <p><b>Hazard:</b> in this shape DuckDB cannot type the VALUES parameters, and duckdb_jdbc's parameter-metadata build
 * throws and catches an exception per parameter while preparing it, so prepare time grows with the caller's stack depth.
 * Execute indexed statements only from a shallow stack — the write channel's drain virtual thread — never from deep
 * inside framework code (a JUnit method measured ~2x slower for the same statement).
 */
public enum MetadataColumn {
    VARIANT, OTHER;

    private static final long WARN_INTERVAL_NANOS = Duration.ofMinutes(10).toNanos();

    /** The metadata expression over the VALUES column {@code md}, or the {@code NULL} literal (nothing to bind). */
    public static String slotSql(MetadataColumn column, String schema) {
        if (column != VARIANT || schema == null) return "NULL";
        return "from_json(md, " + CassetteBatchWriter.varcharLiteral(schema) + ")::VARIANT";
    }

    /**
     * Whether a failed indexed INSERT is retried once with NULL metadata: only for a non-transient error
     * ({@link DuckDbErrors#isTransient}, e.g. the cast's "Invalid Input Error: Malformed JSON") that is not a catalog or
     * constraint error (a missing table, a CHECK/NOT NULL violation: metadata cannot cause those, and the NULL retry would
     * fail the same way). Transient or unknown errors (a commit conflict with compaction, OOM, an interrupt) propagate
     * with the metadata to the write channel's retry loop.
     */
    static boolean retryWithNullMetadata(SQLException e) {
        if (DuckDbErrors.isTransient(e)) return false;
        String msg = e.getMessage() == null ? "" : e.getMessage();
        return !msg.startsWith("Catalog Error") && !msg.startsWith("Constraint Error");
    }

    /** The type of {@code lake.main.<table>.metadata}; null when the table is not visible (yet). */
    public static MetadataColumn of(Connection conn, String table) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT data_type FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ? AND column_name = 'metadata'")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                return "VARIANT".equalsIgnoreCase(rs.getString(1)) ? VARIANT : OTHER;
            }
        }
    }

    /** Whether {@code lake.main.<table>} has {@code column} (e.g. {@code ix_stamp}). */
    public static boolean hasColumn(Connection conn, String table, String column) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ? AND column_name = ?")) {
            ps.setString(1, table);
            ps.setString(2, column);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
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
