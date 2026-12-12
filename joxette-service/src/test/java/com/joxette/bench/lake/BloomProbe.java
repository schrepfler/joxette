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
public final class BloomProbe {

    /** @param evidence the DuckDB version, each attempt and the function results {@code written}/{@code usedForSkipping} rest on */
    public record Outcome(boolean written, boolean usedForSkipping, String evidence) {
        public Outcome {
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

    /** The long member's values: even numbers by the same layout, absent odd one inside every range. */
    static final String ABSENT_N = "107";
    static final String PRESENT_N = "106";
    /** Rows holding the present value: one row group, value j=5 of the 50 per group, in 2048 rows (5, 55, ... 2005). */
    static final int EXPECTED_PRESENT_ROWS = 41;

    /** One equality filter: {@code template} has {@code {}} for the value (twice for the long form). */
    private record Form(String label, String template, String absent, String present, boolean variant, boolean guard) {
        String name() {
            return label.replace("{}", absent);
        }

        String where(String value) {
            return template.replace("{}", value);
        }
    }

    private BloomProbe() {
    }

    public static Outcome run(BenchStore store) {
        List<String> ev = new ArrayList<>();
        Path dir = null;
        try {
            dir = Files.createTempDirectory("bloom-probe");
            String bucket = store.createBucket("bloomprobe-" + UUID.randomUUID().toString().substring(0, 8));
            Path catalog = dir.resolve("probe.ducklake");
            BuiltLake lake = new BuiltLake(Layout.L1, "bloom", "fresh", catalog, "s3://" + bucket + "/", "t", List.of(), null,
                    Instant.now(), null);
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
                // k: string member (even numbers as text), n: long member, s: the same text as a plain column (positive control)
                st.execute("CREATE TABLE lake.main.t (id INTEGER, v VARIANT, s VARCHAR)");
                String evenNo = "2 * (((i % " + ROW_GROUP + ") % 50) * 10 + (i // " + ROW_GROUP + "))";
                st.execute("INSERT INTO lake.main.t SELECT i, ('{\"k\":\"k' || printf('%04d', " + evenNo + ") || '\",\"n\":' || "
                        + evenNo + " || '}')::JSON::VARIANT, 'k' || printf('%04d', " + evenNo + ") FROM range(" + ROWS + ") r(i)");
                String file = scalar(st, "SELECT data_file FROM ducklake_list_files('lake', 't')");
                ev.add("DuckLake default write (no bloom option set): " + file);

                String on = "s3://" + bucket + "/control/bloom-on.parquet";
                String off = "s3://" + bucket + "/control/bloom-off.parquet";
                st.execute("COPY (SELECT id, v, s FROM lake.main.t) TO '" + on + "' (FORMAT parquet, ROW_GROUP_SIZE " + ROW_GROUP
                        + ", WRITE_BLOOM_FILTER true)");
                st.execute("COPY (SELECT id, v, s FROM lake.main.t) TO '" + off + "' (FORMAT parquet, ROW_GROUP_SIZE " + ROW_GROUP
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
                try (Statement q = c.createStatement(); ResultSet rs = q.executeQuery("SELECT path_in_schema, encodings, count(*) FILTER"
                        + " (bloom_filter_offset IS NOT NULL) FROM parquet_metadata('" + file + "') WHERE path_in_schema IN ('v, typed_value, n,"
                        + " typed_value', 's') GROUP BY ALL ORDER BY 1")) {
                    while (rs.next()) {
                        ev.add("parquet_metadata(DuckLake file): column '" + rs.getString(1) + "' encodings " + rs.getString(2)
                                + ", bloom filters in " + rs.getInt(3) + " row groups");
                    }
                }
                boolean written = lakeMeta[0] > 0;

                st.execute("SET enable_external_file_cache = false");
                st.execute(IoCapture.ENABLE);
                // filter forms; {} is the value. The first three are the production arm I forms (StreamSql#pushdown)
                // for the string member, the long member (text test plus typed test), then other spellings, then the
                // plain-column positive control
                List<Form> forms = List.of(
                        new Form("production string: CAST(v.k AS VARCHAR) IN ('{}')", "CAST(v.k AS VARCHAR) IN ('{}')", ABSENT, PRESENT, true, true),
                        new Form("production long: CAST(v.n AS VARCHAR) IN ('{}') AND TRY_CAST(v.n AS BIGINT) = {}",
                                "CAST(v.n AS VARCHAR) IN ('{}') AND TRY_CAST(v.n AS BIGINT) = {}", ABSENT_N, PRESENT_N, true, false),
                        new Form("variant_extract(v, 'k')::VARCHAR = '{}'", "variant_extract(v, 'k')::VARCHAR = '{}'", ABSENT, PRESENT, true, false),
                        new Form("v.k::VARCHAR = '{}'", "v.k::VARCHAR = '{}'", ABSENT, PRESENT, true, false),
                        new Form("variant_extract(v, 'k') = '{}'::VARIANT", "variant_extract(v, 'k') = '{}'::VARIANT", ABSENT, PRESENT, true, false),
                        new Form("plain column: s = '{}'", "s = '{}'", ABSENT, PRESENT, false, true),
                        new Form("plain column: CAST(s AS VARCHAR) IN ('{}')", "CAST(s AS VARCHAR) IN ('{}')", ABSENT, PRESENT, false, true));
                boolean used = false;
                boolean plainUsed = false;
                boolean valid = true;
                List<String> invalid = new ArrayList<>();
                for (Form f : forms) {
                    int[] lakeA = measure(c, rowGroups, "SELECT count(*) FROM lake.main.t WHERE " + f.where(f.absent()));
                    int[] lakeP = measure(c, rowGroups, "SELECT count(*) FROM lake.main.t WHERE " + f.where(f.present()));
                    String fileSql = "SELECT count(*) FROM read_parquet('%s') WHERE " + f.template();
                    int[] offA = measure(c, rowGroups, fileSql.formatted(off).replace("{}", f.absent()));
                    int[] onA = measure(c, rowGroups, fileSql.formatted(on).replace("{}", f.absent()));
                    int[] onP = measure(c, rowGroups, fileSql.formatted(on).replace("{}", f.present()));
                    ev.add(f.name() + ":");
                    ev.add("    " + touchedLine("DuckLake scan", lakeA, lakeP, f));
                    ev.add("    " + touchedLine("read_parquet() bloom on control", onA, onP, f));
                    ev.add("    absent value, read_parquet() bloom off control: " + offA[0] + " row groups touched");
                    boolean skips = lakeA[1] == 0 && lakeA[0] < offA[0];
                    if (f.variant()) used |= skips; else plainUsed |= skips;
                    if (lakeP[1] != EXPECTED_PRESENT_ROWS || lakeA[1] != 0) {
                        valid = false;
                        invalid.add(f.name() + " counted " + lakeA[1] + "/" + lakeP[1] + " rows");
                    }
                    if (f.guard() && !(onA[0] < offA[0])) {
                        valid = false;
                        invalid.add(f.name() + " bloom-on control touched " + onA[0] + " not fewer than bloom-off " + offA[0]);
                    }
                }
                used &= written;
                int groups = lakeMeta[1];
                ev.add("validity: " + (valid ? "ok" : "FAILED " + invalid) + "; " + groups + " row groups of " + ROW_GROUP
                        + " rows (" + ROWS + " rows), present value counts " + EXPECTED_PRESENT_ROWS + " rows, absent 0, "
                        + "bloom-on control touches fewer row groups than bloom-off for the guard forms (production string, plain column)");
                ev.add("setting: " + (!written ? "n/a, no bloom filter written"
                        : "none needed to write them, the DuckLake write path writes the member's bloom filters by default"
                          + " (DuckDB Parquet writer default write_bloom_filter=true; no DuckLake option changes it)"
                          + (used ? "; reads use them with no setting" : "; no setting found that makes the DuckLake scan use them")));
                ev.add("conclusion: " + (used ? "DuckLake scans skip row groups on the VARIANT member via bloom filters"
                        : plainUsed ? "DuckLake scans use bloom filters on a plain VARCHAR column but NOT on the VARIANT member"
                                + " (the member filter is not pushed into the Parquet reader through the DuckLake scan)"
                        : "DuckLake scans do not use bloom filters at all (not even on a plain VARCHAR column), although"
                                + " read_parquet() on the same file does"));
                ev.add("usedForSkipping = written && some VARIANT-member form touches fewer row groups through the DuckLake scan"
                        + " than read_parquet() on the no-bloom control");
                if (!valid) throw new IllegalStateException("bloom probe invalid: " + invalid + "\n" + String.join("\n", ev));
                return new Outcome(written, used, String.join("\n", ev));
            }
        } catch (SQLException | IOException e) {
            throw new IllegalStateException("bloom probe failed after: " + String.join(" | ", ev), e);
        } finally {
            deleteQuietly(dir);
        }
    }

    private static String touchedLine(String label, int[] absent, int[] present, Form f) {
        return "row groups touched, " + label + ": absent value " + f.absent() + " " + absent[0] + " (" + absent[1] + " rows), "
                + "present value " + f.present() + " " + present[0] + " (" + present[1] + " rows)";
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
