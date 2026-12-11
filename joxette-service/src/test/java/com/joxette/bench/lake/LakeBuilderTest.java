package com.joxette.bench.lake;

import com.joxette.bench.BenchStore;
import com.joxette.bench.data.ShapeProfile;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.data.Tier;
import com.joxette.compaction.CassetteCatalogStats;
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
 * Focus 1). Built at 4 000 messages a batch (production: 10 000) so S0 is three batches: two written straight to Parquet
 * and a tail of 2 000 that stays inlined until the flush, giving the flush something to do and the merge several files
 * per partition (at 10 000, S0 is one batch and one file per partition, and compaction has nothing to merge).
 */
class LakeBuilderTest {

    static final Instant END = Instant.parse("2026-12-11T00:00:00Z");
    static final int TEST_BATCH = 4_000;

    @TempDir static Path dir;
    static BenchStore store;
    static LakeBuilder builder;
    static final Map<String, BuiltLake> LAKES = new LinkedHashMap<>();
    /** Fresh bucket bytes measured before its twin was made. */
    static final Map<Layout, Long> FRESH_BYTES_BEFORE_TWIN = new LinkedHashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        store = BenchStore.start();
        ShapeProfile profile = LakeBuilder.committedProfile();
        builder = new LakeBuilder(store, dir, profile).withBatchSize(TEST_BATCH);
        SyntheticGenerator gen = new SyntheticGenerator(profile, 42L, END);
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

    // ---- helpers ----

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
