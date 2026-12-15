package com.joxette.compaction;

import com.joxette.db.DuckDbSession;
import com.joxette.db.DuckLakeManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Reads per-table layout numbers for the cassette tables ({@code entity_*}, {@code general_*})
 * from the DuckLake catalog metadata: live Parquet data files and inlined (not yet flushed) rows.
 * Metadata only — nothing here touches object storage.
 *
 * <ul>
 *   <li>Files come from {@code ducklake_table_info('lake')} ({@code file_count} = live data files).</li>
 *   <li>Inlined rows come from the catalog's {@code ducklake_inlined_data_tables} registry: one
 *       {@code ducklake_inlined_data_<table_id>_<schema_version>} table per table and schema version,
 *       where a live row has {@code _ducklake_end_snapshot IS NULL}.</li>
 * </ul>
 *
 * <p>Callers own the connection's monitor ({@code synchronized(conn)}); this class never runs on
 * the shared connection by itself. Any failure (e.g. a connection without a DuckLake catalog) is
 * logged at DEBUG and yields what was read so far, after rolling the connection back.
 */
public final class CassetteCatalogStats {

    private static final Logger log = LoggerFactory.getLogger(CassetteCatalogStats.class);

    private static final String META = "__ducklake_metadata_" + DuckLakeManager.CATALOG_NAME;

    /** Layout numbers for one cassette table. */
    public record TableStats(long dataFiles, long inlinedRows) {}

    private CassetteCatalogStats() {}

    /** True for the lake tables compaction manages. */
    public static boolean isCassetteTable(String tableName) {
        return tableName != null && (tableName.startsWith("entity_") || tableName.startsWith("general_"));
    }

    /**
     * Stats for every cassette table, keyed by table name (sorted). Tables without inlined rows
     * report {@code inlinedRows = 0}. Returns an empty map when the catalog can't be read.
     */
    public static Map<String, TableStats> read(Connection conn) {
        Map<String, Long> files = dataFileCounts(conn);
        Map<String, Long> inlined = inlinedRowCounts(conn);
        Map<String, TableStats> out = new TreeMap<>();
        files.forEach((t, n) -> out.put(t, new TableStats(n, inlined.getOrDefault(t, 0L))));
        inlined.forEach((t, n) -> out.putIfAbsent(t, new TableStats(0, n)));
        return out;
    }

    /** Live data files per cassette table, from {@code ducklake_table_info}. */
    public static Map<String, Long> dataFileCounts(Connection conn) {
        Map<String, Long> out = new HashMap<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT table_name, file_count FROM ducklake_table_info('"
                     + DuckLakeManager.CATALOG_NAME + "')")) {
            while (rs.next()) {
                String table = rs.getString(1);
                if (isCassetteTable(table)) out.merge(table, rs.getLong(2), Long::sum);
            }
        } catch (SQLException e) {
            log.debug("Could not read ducklake_table_info: {}", e.getMessage());
            DuckDbSession.rollbackQuietly(conn, "cassette stats: ducklake_table_info");
        }
        return out;
    }

    /** Inlined, not yet flushed rows per cassette table. */
    public static Map<String, Long> inlinedRowCounts(Connection conn) {
        return inlinedRowCounts(conn, null);
    }

    /** Inlined, not yet flushed rows of one cassette table ({@code 0} when none or unreadable). */
    public static long inlinedRowCount(Connection conn, String tableName) {
        return inlinedRowCounts(conn, tableName).getOrDefault(tableName, 0L);
    }

    /**
     * Data files of {@code tableName} (bare name, e.g. {@code entity_order}) that carry inlined deletions not yet
     * flushed: a flush writes one delete file for each, reading the file's existing delete file first, one at a time
     * (duckdb/ducklake#2038), so this predicts how long it pauses on object storage. Read from the catalog's
     * {@code ducklake_inlined_delete_<table_id>} table (DuckLake deletes a deletion from it once flushed; embedded
     * catalog naming). {@code 0} when the table has none or doesn't exist; {@code -1} when the catalog can't be read.
     */
    public static long pendingDeleteFiles(Connection conn, String tableName) {
        try {
            synchronized (conn) {
                Long tableId = null;
                try (PreparedStatement ps = conn.prepareStatement("SELECT table_id FROM " + META + ".ducklake_table t "
                        + "JOIN " + META + ".ducklake_schema s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL "
                        + "WHERE t.end_snapshot IS NULL AND s.schema_name = 'main' AND t.table_name = ?")) {
                    ps.setString(1, tableName);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) tableId = rs.getLong(1);
                    }
                }
                if (tableId == null) return 0;
                // created on a table's first inlined deletion; the metadata database is hidden from duckdb_tables()
                String inlined = "ducklake_inlined_delete_" + tableId;
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT count(DISTINCT file_id) FROM " + META + "." + inlined)) {
                    return rs.next() ? rs.getLong(1) : 0;
                } catch (SQLException e) {
                    if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                        DuckDbSession.rollbackQuietly(conn, "cassette stats: no inlined deletions");
                        return 0;
                    }
                    throw e;
                }
            }
        } catch (SQLException e) {
            log.debug("Could not count pending delete files of {}: {}", tableName, e.getMessage());
            DuckDbSession.rollbackQuietly(conn, "cassette stats: pending delete files");
            return -1;
        }
    }

    private static Map<String, Long> inlinedRowCounts(Connection conn, String onlyTable) {
        List<String[]> inlinedTables = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT t.table_name, it.table_name "
                             + "FROM " + META + ".ducklake_inlined_data_tables it "
                             + "JOIN " + META + ".ducklake_table t "
                             + "  ON t.table_id = it.table_id AND t.end_snapshot IS NULL")) {
            while (rs.next()) {
                String table = rs.getString(1);
                if (isCassetteTable(table) && (onlyTable == null || onlyTable.equals(table))) {
                    inlinedTables.add(new String[] {table, rs.getString(2)});
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read ducklake_inlined_data_tables: {}", e.getMessage());
            DuckDbSession.rollbackQuietly(conn, "cassette stats: inlined data tables");
            return Map.of();
        }
        Map<String, Long> out = new HashMap<>();
        for (String[] pair : inlinedTables) {
            String inlinedTable = pair[1].replace("\"", "\"\"");
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM " + META + ".\"" + inlinedTable
                         + "\" WHERE _ducklake_end_snapshot IS NULL")) {
                if (rs.next()) out.merge(pair[0], rs.getLong(1), Long::sum);
            } catch (SQLException e) {
                // An inlined table of an old schema version may already be gone.
                log.debug("Could not count inlined rows in {}: {}", pair[1], e.getMessage());
                DuckDbSession.rollbackQuietly(conn, "cassette stats: inlined row count");
            }
        }
        return out;
    }
}
