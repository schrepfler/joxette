package com.joxette.bench.lake;

import com.joxette.bench.BenchStore;
import com.joxette.bench.data.ShapeProfile;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.data.Tier;
import com.joxette.compaction.CassetteCatalogStats;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * L0 and L1 built from S0 through the production writers, flushed, and their compacted twins (spec 6.1, 6.3; Review
 * Focus 1). Batches are the production 2 000 (all inlined); the threshold flush runs above 4 000 inlined rows a table
 * (production: 50 000, which S0 never reaches), so S0 gets one threshold flush and a final flush of 4 000 rows, and the
 * merge has several files per partition. S0 spans 2026-11-30 23:30 to 2026-12-01 00:30 UTC, across a day and a month
 * boundary, so recorded_at partitioning has two partitions to tell apart.
 */
@Tag("benchmark")
class LakeBuilderTest {

    static final Instant END = Instant.parse("2026-12-01T00:30:00Z");
    static final long TEST_FLUSH_ROWS = 4_000;

    @TempDir static Path dir;
    static BenchStore store;
    static LakeBuilder builder;
    static SyntheticGenerator gen;
    static final Map<String, BuiltLake> LAKES = new LinkedHashMap<>();
    /** Fresh bucket bytes measured before its twin was made. */
    static final Map<Layout, Long> FRESH_BYTES_BEFORE_TWIN = new LinkedHashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        store = BenchStore.start();
        ShapeProfile profile = LakeBuilder.committedProfile();
        builder = new LakeBuilder(store, dir, profile).withFlushRows(TEST_FLUSH_ROWS);
        gen = new SyntheticGenerator(profile, 42L, END);
        for (Layout layout : List.of(Layout.L0, Layout.L1)) {
            BuiltLake fresh = builder.build(layout, "s0", () -> gen.generate(Tier.S0));
            FRESH_BYTES_BEFORE_TWIN.put(layout, store.bucketBytes(fresh.bucket()));
            LAKES.put(layout + "/fresh", fresh);
            LAKES.put(layout + "/compacted", builder.compactedTwin(fresh));
        }
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (store == null) return;
        try {
            for (BuiltLake lake : LAKES.values()) {
                try (Connection c = builder.open(lake)) {
                    System.out.printf("[bench-lake] %s %s %s: bucket %d bytes, %d objects, %d live data files, catalog %d bytes%n",
                            lake.dataset(), lake.layout(), lake.state(), store.bucketBytes(lake.bucket()),
                            store.listKeys(lake.bucket()).size(), liveFiles(c), Files.size(lake.catalogFile()));
                }
            }
        } finally {
            store.close();
        }
    }

    static Stream<BuiltLake> lakes() {
        return LAKES.values().stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lakes")
    void sameRowsInEveryLayout(BuiltLake lake) throws Exception {
        List<Long> baseline = generalRows(LAKES.get("L0/fresh"));
        assertThat(baseline).hasSize((int) Tier.S0.messages());
        assertThat(generalRows(lake)).isEqualTo(baseline);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lakes")
    void nothingInlinedAfterBuild(BuiltLake lake) throws Exception {
        try (Connection c = builder.open(lake)) {
            Map<String, CassetteCatalogStats.TableStats> stats = CassetteCatalogStats.read(c);
            assertThat(stats).containsKeys(lake.generalTable(), "entity_fixture");
            assertThat(stats.values()).allSatisfy(s -> {
                assertThat(s.inlinedRows()).isZero();
                assertThat(s.dataFiles()).isPositive();
            });
        }
        if (lake.state().equals("fresh")) {
            // not vacuous: the tail batch was inlined before the flush
            assertThat(builder.inlinedBeforeFlush(lake)).isPositive();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lakes")
    void l1RowsCarryTheStamp(BuiltLake lake) throws Exception {
        for (String table : List.of(lake.generalTable(), "entity_fixture")) {
            try (Connection c = builder.open(lake); Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FILTER (WHERE metadata IS NULL), "
                         + "count(*) FILTER (WHERE metadata IS NOT NULL), "
                         + "list(DISTINCT CAST(metadata.stamp AS VARCHAR)) FILTER (WHERE metadata IS NOT NULL) "
                         + "FROM lake.main." + table)) {
                rs.next();
                if (lake.layout() == Layout.L1) {
                    assertThat(rs.getLong(1)).as(table + " rows with NULL metadata").isZero();
                    assertThat(lake.stamps()).isNotEmpty();
                    assertThat(stringList(rs.getArray(3))).isNotEmpty().isSubsetOf(lake.stamps());
                } else {
                    assertThat(rs.getLong(2)).as(table + " rows with metadata").isZero();
                    assertThat(lake.stamps()).isEmpty();
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Layout.class, names = {"L0", "L1"})
    void compactedTwinHasFewerFilesSameRows(Layout layout) throws Exception {
        BuiltLake fresh = LAKES.get(layout + "/fresh");
        BuiltLake twin = LAKES.get(layout + "/compacted");
        assertThat(twin.bucket()).isNotEqualTo(fresh.bucket());
        assertThat(twin.catalogFile()).isNotEqualTo(fresh.catalogFile());
        try (Connection f = builder.open(fresh); Connection t = builder.open(twin)) {
            assertThat(liveFiles(t)).isLessThan(liveFiles(f));
            assertThat(filePaths(t)).isNotEmpty().allSatisfy(p -> assertThat(p).startsWith(twin.dataPath()));
            assertThat(filePaths(f)).isNotEmpty().allSatisfy(p -> assertThat(p).startsWith(fresh.dataPath()));
            assertThat(count(t, "entity_fixture")).isEqualTo(count(f, "entity_fixture"));
        }
        assertThat(generalRows(twin)).isEqualTo(generalRows(fresh));
        // the fresh lake is untouched: no merge or cleanup reached its bucket
        assertThat(store.bucketBytes(fresh.bucket())).isEqualTo(FRESH_BYTES_BEFORE_TWIN.get(layout));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lakes")
    void recordedAtFollowsKafkaTimestamp(BuiltLake lake) throws Exception {
        // the partitions S0's timestamps imply: rows per UTC day of kafka_timestamp + the builder's delay
        Map<Long, Long> expectedPerDay = new java.util.TreeMap<>();
        gen.generate(Tier.S0).forEach(r -> expectedPerDay.merge(
                Math.floorDiv(LakeBuilder.recordedAt(r.timestamp(), r.partition(), r.offset()).toEpochMilli(), 86_400_000L),
                1L, Long::sum));
        long nov30 = java.time.LocalDate.parse("2026-11-30").toEpochDay();
        assertThat(expectedPerDay.keySet()).containsExactly(nov30, nov30 + 1);
        int nov = (2026 - 1970) * 12 + 10;
        try (Connection c = builder.open(lake); Statement st = c.createStatement()) {
            for (String table : List.of(lake.generalTable(), "entity_fixture")) {
                try (ResultSet rs = st.executeQuery("SELECT min(epoch_ms(recorded_at) - epoch_ms(kafka_timestamp)), "
                        + "max(epoch_ms(recorded_at) - epoch_ms(kafka_timestamp)) FROM lake.main." + table)) {
                    rs.next();
                    assertThat(rs.getLong(1)).as(table + " min delay").isGreaterThanOrEqualTo(50);
                    assertThat(rs.getLong(2)).as(table + " max delay").isLessThan(500);
                }
            }
            Map<Long, Long> perDay = new java.util.TreeMap<>();
            try (ResultSet rs = st.executeQuery("SELECT epoch_ms(recorded_at) // 86400000, count(*) FROM lake.main."
                    + lake.generalTable() + " GROUP BY 1")) {
                while (rs.next()) perDay.put(rs.getLong(1), rs.getLong(2));
            }
            assertThat(perDay).isEqualTo(expectedPerDay);
            // and the files sit in those partitions: general by day, entity by month
            assertThat(partitionValues(c, lake.generalTable())).containsExactlyInAnyOrderElementsOf(expectedPerDay.keySet());
            assertThat(partitionValues(c, "entity_fixture")).containsExactlyInAnyOrder((long) nov, (long) nov + 1);
        }
    }

    @org.junit.jupiter.api.Test
    void compactInPlaceMergesTheLakeItself() throws Exception {
        BuiltLake fresh = builder.build(Layout.L0, "s0-in-place", () -> gen.generate(Tier.S0));
        List<Long> rows = generalRows(fresh);
        long freshFiles;
        try (Connection c = builder.open(fresh)) {
            freshFiles = liveFiles(c);
        }
        BuiltLake compacted = builder.compactInPlace(fresh);
        assertThat(compacted.state()).isEqualTo("compacted");
        assertThat(compacted.catalogFile()).isEqualTo(fresh.catalogFile());
        assertThat(compacted.dataPath()).isEqualTo(fresh.dataPath());
        try (Connection c = builder.open(compacted)) {
            long files = liveFiles(c);
            assertThat(files).isLessThan(freshFiles);
            assertThat(CassetteCatalogStats.inlinedRowCounts(c).values()).allSatisfy(n -> assertThat(n).isZero());
            // cleanup removed the merged files: the bucket holds just the live ones
            assertThat(store.listKeys(compacted.bucket())).hasSize((int) files);
        }
        assertThat(generalRows(compacted)).isEqualTo(rows);
    }

    // ---- helpers ----

    /** The partition values (the number after the last {@code =} of a path's partition directory) of a table's live files. */
    static java.util.Set<Long> partitionValues(Connection c, String table) throws SQLException {
        java.util.Set<Long> out = new java.util.TreeSet<>();
        java.util.regex.Pattern p = java.util.regex.Pattern.compile("=(\\d+)/[^/]+$");
        try (PreparedStatement ps = c.prepareStatement("SELECT data_file FROM ducklake_list_files('lake', ?)")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    java.util.regex.Matcher m = p.matcher(rs.getString(1));
                    assertThat(m.find()).as("partition directory in " + rs.getString(1)).isTrue();
                    out.add(Long.parseLong(m.group(1)));
                }
            }
        }
        return out;
    }

    /** (partition, offset) of every general row, sorted. */
    static List<Long> generalRows(BuiltLake lake) throws SQLException {
        List<Long> out = new ArrayList<>();
        try (Connection c = builder.open(lake); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_partition, kafka_offset FROM lake.main." + lake.generalTable()
                     + " ORDER BY 1, 2")) {
            while (rs.next()) out.add(((long) rs.getInt(1) << 40) | rs.getLong(2));
        }
        return out;
    }

    static long count(Connection c, String table) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM lake.main." + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    static long liveFiles(Connection c) throws SQLException {
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT sum(file_count) FROM ducklake_table_info('lake')")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    static List<String> filePaths(Connection c) throws SQLException {
        List<String> out = new ArrayList<>();
        List<String> tables = new ArrayList<>();
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT table_name FROM ducklake_table_info('lake')")) {
            while (rs.next()) tables.add(rs.getString(1));
        }
        for (String table : tables) {
            try (PreparedStatement ps = c.prepareStatement("SELECT data_file FROM ducklake_list_files('lake', ?)")) {
                ps.setString(1, table);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) out.add(rs.getString(1));
                }
            }
        }
        return out;
    }

    static List<String> stringList(java.sql.Array array) throws SQLException {
        if (array == null) return List.of();
        List<String> out = new ArrayList<>();
        for (Object o : (Object[]) array.getArray()) out.add(String.valueOf(o));
        return out;
    }
}
