package com.joxette.bench.query;

import com.joxette.bench.BenchStore;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Row groups touched (spec 6.5): the distinct (file, row group) pairs a data read starts in, a row group's span being its
 * column chunks ({@code [dictionary or data page offset, + total_compressed_size)} from {@code parquet_metadata}).
 * "Starts in", as {@code MetadataIndexReadExactnessTest} counts: the reader fetches page headers a little past a small
 * chunk, which would otherwise count its neighbour.
 *
 * <p>The chunk offsets come from each file's footer, read once per file on a separate in-memory DuckDB (its own
 * instance, so the measured instance's caches and logs are untouched), and kept: data files are immutable. That costs one
 * footer read per new file after the measured run, not in it.
 */
public final class RowGroupMap implements AutoCloseable {

    private final BenchStore store;
    private final Map<String, List<long[]>> chunksByFile = new HashMap<>();
    private Connection conn;

    public RowGroupMap(BenchStore store) {
        this.store = store;
    }

    /** Row groups touched by {@code dataReads} (store path → reads {@code [pos, end)}). */
    public int touched(Map<String, List<long[]>> dataReads) throws SQLException {
        int n = 0;
        for (Map.Entry<String, List<long[]>> e : dataReads.entrySet()) {
            List<long[]> chunks = chunks(e.getKey());   // [start, end, row group]
            Set<Long> groups = new HashSet<>();
            for (long[] r : e.getValue()) {
                for (long[] c : chunks) {
                    if (r[0] >= c[0] && r[0] < c[1]) groups.add(c[2]);
                }
            }
            n += groups.size();
        }
        return n;
    }

    /** The file's column chunks as {@code [start, end, row group id]}. */
    List<long[]> chunks(String path) throws SQLException {
        List<long[]> cached = chunksByFile.get(path);
        if (cached != null) return cached;
        List<long[]> out = new ArrayList<>();
        try (PreparedStatement ps = connection().prepareStatement(
                "SELECT row_group_id, CASE WHEN dictionary_page_offset > 0 AND dictionary_page_offset < data_page_offset"
                        + " THEN dictionary_page_offset ELSE data_page_offset END AS start, total_compressed_size"
                        + " FROM parquet_metadata(?)")) {
            ps.setString(1, path);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long start = rs.getLong(2);
                    out.add(new long[] {start, start + rs.getLong(3), rs.getLong(1)});
                }
            }
        }
        chunksByFile.put(path, out);
        return out;
    }

    private Connection connection() throws SQLException {
        if (conn == null) {
            conn = DriverManager.getConnection("jdbc:duckdb:");
            try (Statement st = conn.createStatement()) {
                st.execute("LOAD httpfs");
                st.execute(store.duckdbSecretSql("bench_row_groups"));
            }
        }
        return conn;
    }

    @Override
    public void close() throws SQLException {
        if (conn != null) conn.close();
        conn = null;
    }
}
