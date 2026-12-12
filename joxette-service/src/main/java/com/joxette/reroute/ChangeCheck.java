package com.joxette.reroute;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Whether a chunk's inputs may be stale (spec 11.5 step 4): an in-scope table had rows deleted or updated (an update is a
 * delete plus an insert) since the plan snapshot, or the plan snapshot no longer exists (expired). Appends, inlined-data
 * flushes and merges never count: S is keyed by logical columns and appended rows were routed with the saved rules.
 *
 * <p>Change kinds, as DuckLake (DuckDB 2.0.1) writes them into {@code lake.snapshots().changes} (pinned by
 * {@code ChangeCheckProbeTest}): a delete or update of inlined or Parquet rows is {@code inlined_delete} (small ones)
 * or {@code tables_deleted_from}; a dropped table is {@code tables_dropped}. All carry table ids. Inserts are
 * {@code inlined_insert}/{@code tables_inserted_into}, a flush {@code flushed_inlined}, a merge {@code merge_adjacent},
 * a rewrite {@code rewrite_delete}: ignored. One trap: flushing <em>inlined deletes</em> made before the plan writes them
 * out as delete files under a new snapshot whose change list says {@code tables_deleted_from}. So a
 * {@code tables_deleted_from} is confirmed with {@code ducklake_table_deletions} over the snapshots since the plan, which
 * attributes flushed deletes to the snapshot that made them.
 *
 * <p>Runs inside the apply's transaction: the transaction's snapshot is the first lake read, so the check and the writes
 * that follow see the same catalog state. Table ids are read from the embedded catalog's metadata database
 * ({@code __ducklake_metadata_lake}), as re-route jobs run only on the embedded catalog (delta 5.1).
 */
public final class ChangeCheck {

    private static final Pattern TABLE = Pattern.compile("[a-z0-9_]+");

    private ChangeCheck() {}

    /**
     * @param tables lake table names in {@code lake.main} ({@code general_<topic>}, {@code entity_<type>}); a name that
     *               never existed since the plan is ignored
     */
    public static boolean changedSince(Connection conn, long planSnapshot, Set<String> tables) throws SQLException {
        if (!snapshotExists(conn, planSnapshot)) return true;
        if (tables.isEmpty()) return false;
        Map<Long, String> ids = tableIds(conn, planSnapshot, tables);
        if (ids.isEmpty()) return false;

        Set<String> toConfirm = new TreeSet<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT kind, unnest(vals) FROM ("
                + "SELECT snapshot_id, unnest(map_keys(changes)) AS kind, unnest(map_values(changes)) AS vals"
                + " FROM lake.snapshots() WHERE snapshot_id > ?) WHERE kind IN"
                + " ('inlined_delete', 'tables_deleted_from', 'tables_dropped')")) {
            ps.setLong(1, planSnapshot);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String table = ids.get(parseId(rs.getString(2)));
                    if (table == null) continue;
                    if (!"tables_deleted_from".equals(rs.getString(1))) return true;
                    toConfirm.add(table);
                }
            }
        }
        long through = currentSnapshot(conn);
        for (String table : toConfirm) {
            if (deletedSince(conn, table, planSnapshot + 1, through)) return true;
        }
        return false;
    }

    private static boolean snapshotExists(Connection conn, long snapshot) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM lake.snapshots() WHERE snapshot_id = ?")) {
            ps.setLong(1, snapshot);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    /** Ids of the named tables in {@code main} that existed at the plan snapshot or later (a re-created one has two). */
    private static Map<Long, String> tableIds(Connection conn, long planSnapshot, Set<String> tables) throws SQLException {
        StringJoiner in = new StringJoiner(", ", "(", ")");
        List<String> names = new ArrayList<>(new TreeSet<>(tables));
        names.forEach(n -> in.add("?"));
        Map<Long, String> ids = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT t.table_id, t.table_name"
                + " FROM __ducklake_metadata_lake.ducklake_table t"
                + " JOIN __ducklake_metadata_lake.ducklake_schema s ON s.schema_id = t.schema_id"
                + " WHERE s.schema_name = 'main' AND t.table_name IN " + in
                + " AND (t.end_snapshot IS NULL OR t.end_snapshot > ?)")) {
            int i = 1;
            for (String n : names) ps.setString(i++, n);
            ps.setLong(i, planSnapshot);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) ids.put(rs.getLong(1), rs.getString(2));
            }
        }
        return ids;
    }

    private static long currentSnapshot(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM lake.current_snapshot()");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /** Whether rows of {@code table} were deleted by a commit in {@code [from, through]}. */
    private static boolean deletedSince(Connection conn, String table, long from, long through) throws SQLException {
        if (!TABLE.matcher(table).matches()) throw new IllegalArgumentException("table name " + table);
        if (from > through) return false;
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM ducklake_table_deletions('lake', 'main', '"
                + table + "', " + from + ", " + through + ") LIMIT 1");
             ResultSet rs = ps.executeQuery()) {
            return rs.next();
        }
    }

    private static Long parseId(String s) {
        try {
            return Long.valueOf(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
