package com.joxette.bench.lake;

import com.joxette.bench.BenchStore;
import com.joxette.bench.query.IoCapture;
import com.joxette.bench.query.RowGroupMap;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * L4 probe (spec 6.1): does DuckDB/DuckLake write Parquet bloom filters for a shredded VARIANT member, and are they used
 * to skip row groups? Builds a tiny dedicated lake (20 480 rows, ten row groups of 2 048) whose member {@code k} has 50
 * values per row group, disjoint between row groups but each group's min/max spanning the others', so statistics cannot
 * prune an absent value that lies inside every range; only a bloom filter (or a dictionary) can.
 *
 * <p><b>Written</b>: the DuckLake data file's {@code parquet_metadata()} has a bloom filter for the member's column chunks.
 * <b>Used</b>: an equality filter on an absent value touches fewer row groups on the DuckLake file than on a control file
 * written with {@code write_bloom_filter false} (same data, same dictionary, no bloom), per the FileSystem log
 * ({@link IoCapture} + {@link RowGroupMap}). The control isolates the bloom filter from dictionary or statistics pruning.
 */
final class BloomProbe {

    /** @param evidence the DuckDB version, each attempt and the function results {@code written}/{@code usedForSkipping} rest on */
    record Outcome(boolean written, boolean usedForSkipping, String evidence) {
        Outcome {
            if (usedForSkipping && !written) throw new IllegalArgumentException("used for skipping but not written");
        }
    }

    static final int ROW_GROUP = 2048;
    static final int ROWS = ROW_GROUP * 10;
    /** The shredded member's leaf column in {@code parquet_metadata().path_in_schema}. */
    static final String MEMBER_COLUMN = "v, typed_value, k, typed_value";
    /** In every row group's min/max range, in no row group's dictionary (values are the even numbers). */
    static final String ABSENT = "k0107";
    /** In exactly one row group (3). */
    static final String PRESENT = "k0106";
    /** DuckLake options that might plausibly switch the Parquet writer's bloom filter; each is tried and reported. */
    static final List<String> OPTION_ATTEMPTS = List.of("parquet_bloom_filter", "write_bloom_filter",
            "parquet_write_bloom_filter", "bloom_filter_false_positive_ratio");

    private BloomProbe() {
    }

    static Outcome run(BenchStore store) {
        List<String> ev = new ArrayList<>();
        Path dir = null;
        try {
            dir = Files.createTempDirectory("bloom-probe");
            String bucket = store.createBucket("bloomprobe-" + UUID.randomUUID().toString().substring(0, 8));
            Path catalog = dir.resolve("probe.ducklake");
            BuiltLake lake = new BuiltLake(Layout.L1, "bloom", "fresh", catalog, "s3://" + bucket + "/", "t", List.of(), null,
                    Instant.now());
            try (Connection c = DriverManager.getConnection("jdbc:duckdb:");
                 RowGroupMap rowGroups = new RowGroupMap(store);
                 Statement st = c.createStatement()) {
                st.execute("INSTALL ducklake");
                st.execute("LOAD ducklake");
                st.execute("INSTALL httpfs");
                st.execute("LOAD httpfs");
                st.execute(store.duckdbSecretSql("bloom_probe"));
                ev.add("DuckDB " + scalar(st, "SELECT version()"));
                st.execute(lake.attachSql(catalog));
                st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
                st.execute("CALL lake.set_option('parquet_row_group_size', " + ROW_GROUP + ")");
                for (String option : OPTION_ATTEMPTS) {
                    ev.add("attempt lake.set_option('" + option + "', true): " + attempt(st,
                            "CALL lake.set_option('" + option + "', true)"));
                }
                st.execute("CREATE TABLE lake.main.t (id INTEGER, v VARIANT)");
                st.execute("INSERT INTO lake.main.t SELECT i, ('{\"k\":\"k' || printf('%04d', 2 * (((i % " + ROW_GROUP
                        + ") % 50) * 10 + (i // " + ROW_GROUP + "))) || '\"}')::JSON::VARIANT FROM range(" + ROWS + ") r(i)");
                String file = scalar(st, "SELECT data_file FROM ducklake_list_files('lake', 't')");
                ev.add("DuckLake default write (no bloom option set): " + file);

                String on = "s3://" + bucket + "/control/bloom-on.parquet";
                String off = "s3://" + bucket + "/control/bloom-off.parquet";
                st.execute("COPY (SELECT id, v FROM lake.main.t) TO '" + on + "' (FORMAT parquet, ROW_GROUP_SIZE " + ROW_GROUP
                        + ", WRITE_BLOOM_FILTER true)");
                st.execute("COPY (SELECT id, v FROM lake.main.t) TO '" + off + "' (FORMAT parquet, ROW_GROUP_SIZE " + ROW_GROUP
                        + ", WRITE_BLOOM_FILTER false)");
                ev.add("control files: COPY ... (FORMAT parquet, ROW_GROUP_SIZE " + ROW_GROUP
                        + ", WRITE_BLOOM_FILTER true|false) to " + on + " and " + off);

                int[] lakeMeta = bloomChunks(st, file);
                int[] onMeta = bloomChunks(st, on);
                int[] offMeta = bloomChunks(st, off);
                ev.add("parquet_metadata(DuckLake file): " + lakeMeta[1] + " row groups, member column '" + MEMBER_COLUMN
                        + "' bloom filters in " + lakeMeta[0] + " of them");
                ev.add("parquet_metadata(control WRITE_BLOOM_FILTER true): member column bloom filters in " + onMeta[0] + " of "
                        + onMeta[1] + " row groups");
                ev.add("parquet_metadata(control WRITE_BLOOM_FILTER false): member column bloom filters in " + offMeta[0]
                        + " of " + offMeta[1] + " row groups");
                ev.add("parquet_bloom_probe(DuckLake file, 'v', '" + ABSENT + "') (top-level column only; the member's leaf"
                        + " name is not accepted): " + attempt(st, "SELECT count(*) FILTER (bloom_filter_excludes) || ' of '"
                        + " || count(*) || ' row groups excluded' FROM parquet_bloom_probe('" + file + "', 'v', '" + ABSENT
                        + "')"));
                boolean written = lakeMeta[0] > 0;

                st.execute("SET enable_external_file_cache = false");
                st.execute(IoCapture.ENABLE);
                String fileQuery = "SELECT count(*) FROM read_parquet('%s') WHERE variant_extract(v, 'k')::VARCHAR = '%s'";
                // the DuckLake scan, each way of writing the equality filter on the member
                List<String> forms = List.of("variant_extract(v, 'k')::VARCHAR = '%s'", "v.k::VARCHAR = '%s'",
                        "variant_extract(v, 'k') = '%s'::VARIANT");
                int bestLakeAbsent = Integer.MAX_VALUE;
                int[] lakeAbsent = null;
                for (String form : forms) {
                    String sql = "SELECT count(*) FROM lake.main.t WHERE " + form;
                    int[] absent = measure(c, rowGroups, sql.formatted(ABSENT));
                    int[] present = measure(c, rowGroups, sql.formatted(PRESENT));
                    ev.add(touchedLine("DuckLake scan, WHERE " + form.replace("%s", "<value>"), absent, present));
                    if (absent[0] < bestLakeAbsent) {
                        bestLakeAbsent = absent[0];
                        lakeAbsent = absent;
                    }
                }
                int[] fileAbsent = measure(c, rowGroups, fileQuery.formatted(file, ABSENT));
                ev.add(touchedLine("read_parquet() on the DuckLake file", fileAbsent,
                        measure(c, rowGroups, fileQuery.formatted(file, PRESENT))));
                int[] onAbsent = measure(c, rowGroups, fileQuery.formatted(on, ABSENT));
                ev.add(touchedLine("read_parquet() on control, bloom on", onAbsent,
                        measure(c, rowGroups, fileQuery.formatted(on, PRESENT))));
                int[] offAbsent = measure(c, rowGroups, fileQuery.formatted(off, ABSENT));
                ev.add(touchedLine("read_parquet() on control, bloom off", offAbsent,
                        measure(c, rowGroups, fileQuery.formatted(off, PRESENT))));

                // used: through the DuckLake scan, the way production reads, fewer row groups than the no-bloom control
                boolean used = written && lakeAbsent[1] == 0 && lakeAbsent[0] < offAbsent[0];
                ev.add("setting: " + (!written ? "n/a, no bloom filter written"
                        : "none needed to write them, the DuckLake write path writes the member's bloom filters by default"
                          + " (DuckDB Parquet writer default write_bloom_filter=true; no DuckLake option changes it)"
                          + (used ? "; reads use them with no setting" : "; no setting found that makes the DuckLake scan use them")));
                ev.add("usedForSkipping = written && absent-value row groups touched through the DuckLake scan (best form: "
                        + lakeAbsent[0] + ") < on the no-bloom control (" + offAbsent[0] + "); read_parquet() on the same bytes"
                        + " touches " + fileAbsent[0]);
                return new Outcome(written, used, String.join("\n", ev));
            }
        } catch (SQLException | IOException e) {
            throw new IllegalStateException("bloom probe failed after: " + String.join(" | ", ev), e);
        } finally {
            deleteQuietly(dir);
        }
    }

    private static String touchedLine(String label, int[] absent, int[] present) {
        return "row groups touched, " + label + ": absent value " + ABSENT + " " + absent[0] + " (" + absent[1] + " rows), "
                + "present value " + PRESENT + " " + present[0] + " (" + present[1] + " rows)";
    }

    /** {row groups touched, rows counted} of a one-count query, from the FileSystem log of that run alone. */
    private static int[] measure(Connection c, RowGroupMap rowGroups, String sql) throws SQLException {
        int rows;
        try (Statement st = c.createStatement()) {
            st.execute(IoCapture.CLEAR);
            rows = Integer.parseInt(scalar(st, sql));
        }
        IoCapture.Capture capture = IoCapture.capture(c);
        return new int[] {rowGroups.touched(capture.dataReads()), rows};
    }

    /** {row groups whose member chunk has a bloom filter, row groups} of a Parquet file. */
    private static int[] bloomChunks(Statement outer, String file) throws SQLException {
        try (Statement st = outer.getConnection().createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FILTER (bloom_filter_offset IS NOT NULL), count(*) FROM"
                + " parquet_metadata('" + file + "') WHERE path_in_schema = '" + MEMBER_COLUMN + "'")) {
            rs.next();
            return new int[] {rs.getInt(1), rs.getInt(2)};
        }
    }

    private static String attempt(Statement outer, String sql) {
        try (Statement st = outer.getConnection().createStatement(); ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? "ok: " + rs.getString(1) : "ok";
        } catch (SQLException e) {
            String m = String.valueOf(e.getMessage());
            return "failed: " + m.lines().findFirst().orElse(m);
        }
    }

    private static String scalar(Statement outer, String sql) throws SQLException {
        try (Statement st = outer.getConnection().createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static void deleteQuietly(Path dir) {
        if (dir == null) return;
        try (Stream<Path> files = Files.walk(dir)) {
            files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        } catch (IOException ignored) {
            // temp dir, best effort
        }
    }
}
