package com.joxette.bench.lake;

import com.joxette.bench.BenchStore;
import com.joxette.bench.data.FixtureIndex;
import com.joxette.bench.data.ShapeProfile;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.data.Tier;
import com.joxette.db.SchemaManager;
import com.joxette.index.FieldIssue;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.replay.MessageRouter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The L2 ({@code ix_stamp}) and L3 ({@code ix_lookup}) prototype write paths on S0 (spec 6.1), with
 * {@link LakeBuilderTest}'s test-sized threshold flush (above 4 000 inlined rows a table), each lake also as a compacted
 * twin. L3 is the L0 lake plus the lookup: the orchestrator measures L0 and L3 on it.
 */
@Tag("benchmark")
class PrototypeLayoutsTest {

    @TempDir static Path dir;
    @TempDir static Path localDir;
    static BenchStore store;
    static LakeBuilder builder;
    static SyntheticGenerator gen;
    static final Map<String, BuiltLake> LAKES = new LinkedHashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        store = BenchStore.start();
        ShapeProfile profile = LakeBuilder.committedProfile();
        builder = new LakeBuilder(store, dir, profile).withFlushRows(LakeBuilderTest.TEST_FLUSH_ROWS);
        gen = new SyntheticGenerator(profile, 42L, LakeBuilderTest.END);
        for (Layout layout : List.of(Layout.L1, Layout.L2, Layout.L3)) {
            BuiltLake fresh = builder.build(layout, "s0", () -> gen.generate(Tier.S0));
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
                    if (lake.layout() == Layout.L1) {
                        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                                "SELECT count(*) FILTER (WHERE metadata.skipped IS NOT NULL) FROM lake.main." + lake.generalTable())) {
                            rs.next();
                            System.out.printf("[bench-lake] %s L1 %s: %d general rows with skipped fields%n",
                                    lake.dataset(), lake.state(), rs.getLong(1));
                        }
                    }
                    if (lake.layout() == Layout.L3) {
                        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT member, "
                                + "count(*), count(*) FILTER (WHERE value IS NULL), count(DISTINCT value) FROM lake.main."
                                + IxLookupWriter.TABLE + " GROUP BY 1 ORDER BY 1")) {
                            while (rs.next()) {
                                System.out.printf("[bench-lake] %s L3 %s ix_lookup %s: %d rows, %d unknown-value rows, "
                                        + "%d distinct values%n", lake.dataset(), lake.state(), rs.getString(1),
                                        rs.getLong(2), rs.getLong(3), rs.getLong(4));
                            }
                        }
                    }
                    System.out.printf("[bench-lake] %s %s %s: bucket %d bytes, %d objects, %d live data files "
                                    + "(ix_lookup %d files, %d rows), catalog %d bytes%n",
                            lake.dataset(), lake.layout(), lake.state(), store.bucketBytes(lake.bucket()),
                            store.listKeys(lake.bucket()).size(), LakeBuilderTest.liveFiles(c),
                            lake.layout() == Layout.L3 ? filesOf(c, IxLookupWriter.TABLE).size() : 0,
                            lake.layout() == Layout.L3 ? LakeBuilderTest.count(c, IxLookupWriter.TABLE) : 0,
                            Files.size(lake.catalogFile()));
                }
            }
        } finally {
            store.close();
        }
    }

    // ---- L2 ----

    @ParameterizedTest
    @ValueSource(strings = {"fresh", "compacted"})
    void l2FileBoundariesMatchL1(String state) throws Exception {
        BuiltLake l1 = LAKES.get("L1/" + state);
        BuiltLake l2 = LAKES.get("L2/" + state);
        for (String table : List.of(l1.generalTable(), "entity_fixture")) {
            Map<String, List<Long>> l1Files = rowsPerFileByPartition(l1, table);
            assertThat(l1Files).as(table).isNotEmpty();
            assertThat(rowsPerFileByPartition(l2, table)).as(table).isEqualTo(l1Files);
        }
        assertThat(l2.stamps()).isEqualTo(l1.stamps());
        assertThat(generalRows(l2)).isEqualTo(generalRows(l1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"fresh", "compacted"})
    void l2StampsMatchTheStoredMetadata(String state) throws Exception {
        BuiltLake l2 = LAKES.get("L2/" + state);
        try (Connection c = builder.open(l2); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FILTER (WHERE ix_stamp IS DISTINCT FROM "
                     + "  CASE WHEN metadata IS NOT NULL AND metadata.skipped IS NULL "
                     + "       THEN CAST(metadata.stamp AS VARCHAR) END), "
                     + "count(ix_stamp), count(*), list(DISTINCT ix_stamp) FILTER (WHERE ix_stamp IS NOT NULL) "
                     + "FROM lake.main." + l2.generalTable())) {
            rs.next();
            assertThat(rs.getLong(1)).as("rows whose ix_stamp breaks the rule").isZero();
            assertThat(rs.getLong(2)).as("rows with a stamp").isPositive();
            assertThat(rs.getLong(3)).isEqualTo(Tier.S0.messages());
            assertThat(LakeBuilderTest.stringList(rs.getArray(4))).isNotEmpty().isSubsetOf(l2.stamps());
        }
    }

    static Stream<Arguments> stampCases() {
        return Stream.of(
                Arguments.of("metadata, nothing skipped", Map.of(), true, true),
                Arguments.of("metadata, a field skipped", Map.of("marketId", FieldIssue.INVALID), true, false),
                Arguments.of("no metadata", Map.of(), false, false));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stampCases")
    void ixStampFollowsTheRule(String name, Map<String, FieldIssue> issues, boolean withMetadata, boolean stamped)
            throws Exception {
        Path root = Files.createTempDirectory(localDir, "stamp-");
        Files.createDirectories(root.resolve("data"));
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:" + root.resolve("config.duckdb"))) {
            try (Statement st = conn.createStatement()) {
                st.execute("INSTALL ducklake");
                st.execute("LOAD ducklake");
                st.execute("ATTACH 'ducklake:" + root.resolve("catalog.ducklake") + "' AS lake (DATA_PATH '"
                        + root.resolve("data") + "/')");
            }
            SchemaManager.createConfigTables(conn);
            MessageRouter router = BenchRouting.router(conn, true, LakeBuilder.committedProfile());
            String topic = FixtureIndex.load().topic();
            TopicIndexPlan plan = router.snapshot().plan(topic);
            String table = "general_" + SchemaManager.normalize(topic);
            try (Statement st = conn.createStatement()) {
                st.execute(IxStampWriter.ddl(table));
            }
            IndexedMetadata md = withMetadata
                    ? IndexedMetadata.of(plan, Map.of("fixture", "123"), Map.of("fixture", 1L),
                            Map.of("marketTypeName", "Match Result", "marketId", 77L), issues)
                    : null;
            ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(topic, 3, 42L, "k", "{}".getBytes());
            try (CassetteBatchWriter writer = IxStampWriter.writer(topic, conn, r -> Instant.ofEpochMilli(r.timestamp()))) {
                writer.writeBatch(List.of(record), Collections.singletonList(null), Collections.singletonList(md),
                        plan.schema());
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT ix_stamp, metadata IS NOT NULL, kafka_offset FROM lake.main." + table)) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo(stamped ? plan.stamp() : null);
                assertThat(rs.getBoolean(2)).isEqualTo(withMetadata);
                assertThat(rs.getLong(3)).isEqualTo(42L);
                assertThat(rs.next()).isFalse();
            }
        }
    }

    // ---- L3 ----

    @ParameterizedTest
    @ValueSource(strings = {"fresh", "compacted"})
    void l3IsL0PlusTheLookup(String state) throws Exception {
        BuiltLake l3 = LAKES.get("L3/" + state);
        assertThat(l3.stamps()).isEmpty();
        assertThat(l3.serves(Layout.L0)).isTrue();
        assertThat(l3.serves(Layout.L3)).isTrue();
        assertThat(l3.serves(Layout.L1)).isFalse();
        assertThat(LAKES.get("L2/" + state).serves(Layout.L2P)).isTrue();
        try (Connection c = builder.open(l3); Statement st = c.createStatement()) {
            for (String table : List.of(l3.generalTable(), "entity_fixture")) {
                try (ResultSet rs = st.executeQuery("SELECT count(*) FILTER (WHERE metadata IS NOT NULL) FROM lake.main." + table)) {
                    rs.next();
                    assertThat(rs.getLong(1)).as(table + " rows with metadata").isZero();
                }
            }
            assertThat(LakeBuilder.inlinedRows(c)).containsKey(IxLookupWriter.TABLE)
                    .allSatisfy((t, n) -> assertThat(n).as(t).isZero());
            assertThat(filesOf(c, IxLookupWriter.TABLE)).isNotEmpty();
        }
        // the lookup is written in the general INSERT's transaction: no snapshot inserts into it alone
        if (state.equals("fresh")) assertThat(lookupOnlySnapshots(l3)).isZero();
        // the lookup leaves the L0 data alone: same batches, flush points and merges as L1 (= L0's layout)
        BuiltLake l1 = LAKES.get("L1/" + state);
        for (String table : List.of(l3.generalTable(), "entity_fixture")) {
            assertThat(rowsPerFileByPartition(l3, table)).as(table).isEqualTo(rowsPerFileByPartition(l1, table));
        }
        assertThat(generalRows(l3)).isEqualTo(generalRows(l1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"fresh", "compacted"})
    void lookupCoversEveryIndexedValue(String state) throws Exception {
        BuiltLake l1 = LAKES.get("L1/" + state);
        BuiltLake l3 = LAKES.get("L3/" + state);
        List<String> members = IxLookupWriter.members(l1.plan());
        assertThat(members).containsExactly("entity:fixture",
                "json:$.marketSet.markets.market[0].marketType.name", "json:$.marketSet.markets.market[0].id");
        Map<String, String> memberSql = Map.of(
                members.get(0), "CAST(metadata.entities.fixture AS VARCHAR)",
                members.get(1), "CAST(metadata.fields.\"marketTypeName\" AS VARCHAR)",
                members.get(2), "CAST(metadata.fields.\"marketId\" AS VARCHAR)");
        // 20 (member, value) pairs from L1's metadata: 7 + 7 + 6
        Random random = new Random(7);
        List<String[]> pairs = new ArrayList<>();
        try (Connection c = builder.open(l1); Statement st = c.createStatement()) {
            for (int m = 0; m < members.size(); m++) {
                List<String> values = new ArrayList<>();
                try (ResultSet rs = st.executeQuery("SELECT DISTINCT " + memberSql.get(members.get(m)) + " AS v FROM lake.main."
                        + l1.generalTable() + " WHERE v IS NOT NULL ORDER BY v")) {
                    while (rs.next()) values.add(rs.getString(1));
                }
                assertThat(values).as(members.get(m)).hasSizeGreaterThan(7);
                Collections.shuffle(values, random);
                for (String v : values.subList(0, m == 2 ? 6 : 7)) pairs.add(new String[] {members.get(m), v});
            }
        }
        assertThat(pairs).hasSize(20);
        try (Connection c1 = builder.open(l1); Connection c3 = builder.open(l3)) {
            for (String[] pair : pairs) {
                String label = pair[0] + "=" + pair[1];
                List<long[]> truth = new ArrayList<>();   // (day, partition, offset)
                try (PreparedStatement ps = c1.prepareStatement("SELECT epoch_ms(recorded_at) // 86400000, kafka_partition, "
                        + "kafka_offset FROM lake.main." + l1.generalTable() + " WHERE " + memberSql.get(pair[0]) + " = ?")) {
                    ps.setString(1, pair[1]);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) truth.add(new long[] {rs.getLong(1), rs.getInt(2), rs.getLong(3)});
                    }
                }
                assertThat(truth).as(label).isNotEmpty();
                List<long[]> lookup = new ArrayList<>();  // (day, partition, min, max, count)
                try (PreparedStatement ps = c3.prepareStatement("SELECT epoch_day, kafka_partition, min_offset, max_offset, "
                        + "row_count FROM lake.main." + IxLookupWriter.TABLE + " WHERE topic = ? AND member = ? AND value = ?")) {
                    ps.setString(1, l3.topic());
                    ps.setString(2, pair[0]);
                    ps.setString(3, pair[1]);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            lookup.add(new long[] {rs.getInt(1), rs.getInt(2), rs.getLong(3), rs.getLong(4), rs.getLong(5)});
                        }
                    }
                }
                for (long[] row : truth) {
                    assertThat(lookup).as(label + " covers day %d partition %d offset %d", row[0], row[1], row[2])
                            .anySatisfy(l -> {
                                assertThat(l[0]).isEqualTo(row[0]);
                                assertThat(l[1]).isEqualTo(row[1]);
                                assertThat(row[2]).isBetween(l[2], l[3]);
                            });
                }
                assertThat(lookup.stream().mapToLong(l -> l[4]).sum()).as(label + " row_count").isEqualTo(truth.size());
            }
        }
    }

    @org.junit.jupiter.api.Test
    void lookupAggregatesPerKeyAndMarksUnknownValues() throws Exception {
        TopicIndexPlan plan;
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:")) {
            SchemaManager.createConfigTables(conn);
            plan = BenchRouting.router(conn, true, LakeBuilder.committedProfile()).snapshot().plan(FixtureIndex.load().topic());
        }
        String topic = plan.topic();
        long day = 20_000;
        IxLookupWriter writer = new IxLookupWriter(r -> Instant.ofEpochMilli(r.timestamp()));
        java.util.function.BiFunction<Integer, Long, ConsumerRecord<String, byte[]>> rec = (partition, offset) ->
                new ConsumerRecord<>(topic, partition, offset, day * 86_400_000L + offset, null, 0, 0, null, new byte[0],
                        new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty());
        IndexedMetadata full = IndexedMetadata.of(plan, Map.of("fixture", "F1"), Map.of("fixture", 1L),
                Map.of("marketTypeName", "Winner", "marketId", 5L), Map.of());
        IndexedMetadata skipped = IndexedMetadata.of(plan, Map.of("fixture", "F1"), Map.of("fixture", 1L),
                Map.of("marketTypeName", "Winner", "marketId", 6L), Map.of("marketId", FieldIssue.COERCED));
        IndexedMetadata absent = IndexedMetadata.of(plan, Map.of(), Map.of(), Map.of(), Map.of());
        List<ConsumerRecord<String, byte[]>> batch = List.of(rec.apply(0, 10L), rec.apply(0, 30L), rec.apply(0, 20L),
                rec.apply(1, 7L), rec.apply(0, 40L));
        List<IndexedMetadata> md = java.util.Arrays.asList(full, full, skipped, absent, null);
        Map<String, String> got = new TreeMap<>();
        writer.aggregate(batch, md, plan).forEach((k, v) -> got.put(
                k.member() + "|" + k.value() + "|" + (k.epochDay() - day) + "|" + k.partition(), v[0] + "-" + v[1] + "#" + v[2]));
        String id = "json:$.marketSet.markets.market[0].id";
        String name = "json:$.marketSet.markets.market[0].marketType.name";
        assertThat(got).isEqualTo(new TreeMap<>(Map.of(
                "entity:fixture|F1|0|0", "10-30#3",
                "entity:fixture|null|0|0", "40-40#1",          // no metadata: every member unknown
                id + "|5|0|0", "10-30#2",
                id + "|null|0|0", "20-40#2",                     // skipped, and no metadata
                name + "|Winner|0|0", "10-30#3",
                name + "|null|0|0", "40-40#1")));                // the absent row (partition 1) adds nothing
    }

    // ---- helpers ----

    /** Snapshots of the fresh L3 lake that inserted into ix_lookup but not into the general table. */
    static long lookupOnlySnapshots(BuiltLake l3) throws SQLException {
        try (Connection c = builder.open(l3); Statement st = c.createStatement()) {
            Map<String, Long> ids = new HashMap<>();
            try (ResultSet rs = st.executeQuery("SELECT table_name, table_id FROM ducklake_table_info('lake')")) {
                while (rs.next()) ids.put(rs.getString(1), rs.getLong(2));
            }
            long lookupId = ids.get(IxLookupWriter.TABLE);
            long generalId = ids.get(l3.generalTable());
            long lookupInserts = 0;
            long lonely = 0;
            List<String> samples = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SELECT changes FROM ducklake_snapshots('lake')")) {
                while (rs.next()) {
                    String changes = rs.getString(1);
                    if (samples.size() < 8) samples.add(changes);
                    java.util.Set<Long> inserted = insertedTables(changes);
                    boolean lookup = inserted.contains(lookupId);
                    boolean general = inserted.contains(generalId);
                    if (lookup) lookupInserts++;
                    if (lookup && !general) lonely++;
                }
            }
            assertThat(lookupInserts).as("snapshots inserting into ix_lookup (table %d): %s", lookupId, samples).isPositive();
            return lonely;
        }
    }

    /** Table ids of a snapshot's insert changes ({@code inlined_insert=[1, 7]}, {@code tables_inserted_into=[...]}). */
    static java.util.Set<Long> insertedTables(String changes) {
        java.util.Set<Long> out = new java.util.HashSet<>();
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("(\\w*insert\\w*)=\\[([^\\]]*)\\]").matcher(changes);
        while (m.find()) {
            for (String id : m.group(2).split(",")) {
                if (!id.isBlank()) out.add(Long.parseLong(id.trim()));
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

    /** Per partition value: the sorted record counts of a table's live files. */
    static Map<String, List<Long>> rowsPerFileByPartition(BuiltLake lake, String table) throws SQLException {
        Map<String, List<Long>> out = new TreeMap<>();
        try (Connection c = builder.open(lake); PreparedStatement ps = c.prepareStatement("""
                SELECT f.path, f.record_count
                FROM __ducklake_metadata_lake.ducklake_data_file f
                JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = f.table_id AND t.end_snapshot IS NULL
                WHERE t.table_name = ? AND f.end_snapshot IS NULL""")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String path = rs.getString(1);
                    // relative to the table's path, or absolute: key by what follows the table's directory
                    int at = path.indexOf(table + "/");
                    String partition = path.substring(at < 0 ? 0 : at + table.length() + 1, path.lastIndexOf('/'));
                    out.computeIfAbsent(partition, k -> new ArrayList<>()).add(rs.getLong(2));
                }
            }
        }
        out.values().forEach(Collections::sort);
        return out;
    }

    static List<String> filesOf(Connection c, String table) throws SQLException {
        List<String> out = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT data_file FROM ducklake_list_files('lake', ?)")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) out.add(rs.getString(1));
            }
        }
        return out;
    }
}
