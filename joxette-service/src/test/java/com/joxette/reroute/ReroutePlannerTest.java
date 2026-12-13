package com.joxette.reroute;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.util.unit.DataSize;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Segments, positions, chunks and stored rows on a real DuckLake (spec 11.4, delta spec 5.2). */
class ReroutePlannerTest {

    static final String TOPIC = "feed.events";
    static final String GENERAL = "lake.main.general_" + SchemaManager.normalize(TOPIC);
    static final Instant D0 = Instant.parse("2026-11-01T00:00:00Z");
    static final Instant END = D0.plus(Duration.ofDays(3));

    @TempDir Path dir;
    Connection conn;
    Connection reroute;
    JoxetteProperties.Reroute settings;
    ReroutePlanner planner;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_" + SchemaManager.normalize(TOPIC), "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
        }
        reroute = ((DuckDBConnection) conn).duplicate();
        settings = new JoxetteProperties.Reroute();
        planner = new ReroutePlanner(reroute, settings, dir.resolve("duckdb-tmp"));
    }

    @AfterEach
    void tearDown() throws Exception {
        reroute.close();
        conn.close();
    }

    void general(Position p) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + GENERAL + " (recorded_at, kafka_offset,"
                + " kafka_partition, kafka_timestamp, kafka_key, kafka_value, headers, message_type)"
                + " VALUES (now(), ?, ?, make_timestamptz(CAST(? AS BIGINT)), NULL, NULL, [], NULL)")) {
            ps.setLong(1, p.offset());
            ps.setInt(2, p.partition());
            ps.setLong(3, p.micros());
            ps.executeUpdate();
        }
    }

    void entity(String id, Position p) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.entity_order (recorded_at, entity_id,"
                + " bucket, message_type, topic, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value,"
                + " headers) VALUES (now(), ?, 0, NULL, ?, ?, ?, make_timestamptz(CAST(? AS BIGINT)), NULL, NULL, [])")) {
            ps.setString(1, id);
            ps.setString(2, TOPIC);
            ps.setLong(3, p.offset());
            ps.setInt(4, p.partition());
            ps.setLong(5, p.micros());
            ps.executeUpdate();
        }
    }

    static Position pos(int day, long ms, int partition, long offset) {
        return new Position(partition, offset, D0.plus(Duration.ofDays(day)).plusMillis(ms));
    }

    /** Which fixture positions each segment holds, by the segment's own bounds; each position in exactly one. */
    static List<List<Position>> assign(List<Segment> segments, List<Position> positions) {
        List<List<Position>> out = new ArrayList<>();
        segments.forEach(s -> out.add(new ArrayList<>()));
        for (Position p : positions) {
            List<Integer> holders = new ArrayList<>();
            for (int i = 0; i < segments.size(); i++) if (segments.get(i).contains(p)) holders.add(i);
            assertThat(holders).as("segments holding %s", p).hasSize(1);
            out.get(holders.getFirst()).add(p);
        }
        return out;
    }

    static void assertContiguous(List<Segment> segments, Instant from, Instant to) {
        assertThat(segments.getFirst().from()).isEqualTo(from);
        assertThat(segments.getLast().to()).isEqualTo(to);
        for (int i = 1; i < segments.size(); i++) {
            Segment a = segments.get(i - 1);
            Segment b = segments.get(i);
            if (a.upper() != null) {
                assertThat(b.lower()).isEqualTo(a.upper());
                assertThat(b.from()).isEqualTo(a.from());
            } else {
                assertThat(b.from()).isEqualTo(a.to());
            }
        }
    }

    @ParameterizedTest(name = "cap {0} -> {1}")
    @CsvSource({"9, 0|1|2", "10, 01|2"})
    void segmentsPackDaysUnderCap(long cap, String expected) throws Exception {
        List<Position> all = new ArrayList<>();
        int[] rows = {4, 5, 6};
        for (int day = 0; day < 3; day++) {
            for (int i = 0; i < rows[day]; i++) {
                Position p = pos(day, 3_600_000L * i, i % 2, day * 100L + i);
                general(p);
                all.add(p);
            }
        }

        List<Segment> segments = planner.segments(TOPIC, D0, END, cap);

        assertContiguous(segments, D0, END);
        List<List<Position>> held = assign(segments, all);
        String days = held.stream()
                .map(ps -> ps.stream().map(p -> String.valueOf(Duration.between(D0, p.kafkaTimestamp()).toDays()))
                        .distinct().collect(Collectors.joining()))
                .collect(Collectors.joining("|"));
        assertThat(days).isEqualTo(expected);
        for (int i = 0; i < segments.size(); i++) {
            try (ReroutePlanner.PlanHandle plan = planner.plan(segments.get(i), List.of(), List.of())) {
                assertThat(plan.positionCount()).isEqualTo(held.get(i).size());
                assertThat(segments.get(i).rows()).isEqualTo(held.get(i).size());
            }
        }
    }

    @Test
    void segmentSplitsOversizedDay() throws Exception {
        List<Position> all = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            Position p = pos(1, i / 4, i % 2, 1000 - i);   // four positions per millisecond
            general(p);
            all.add(p);
        }
        general(all.get(7));   // a redelivered copy: one position, two rows

        List<Segment> segments = planner.segments(TOPIC, D0, END, 10);

        assertThat(segments).hasSize(3);
        assertContiguous(segments, D0, END);
        List<Position> sorted = new ArrayList<>(new TreeSet<>(all));
        List<List<Position>> held = assign(segments, all.stream().distinct().toList());
        assertThat(held.get(0)).containsExactlyInAnyOrderElementsOf(sorted.subList(0, 10));
        assertThat(held.get(1)).containsExactlyInAnyOrderElementsOf(sorted.subList(10, 20));
        assertThat(held.get(2)).containsExactlyInAnyOrderElementsOf(sorted.subList(20, 25));
        long[] counts = new long[3];
        for (int i = 0; i < 3; i++) {
            try (ReroutePlanner.PlanHandle plan = planner.plan(segments.get(i), List.of(), List.of())) {
                counts[i] = plan.positionCount();
            }
        }
        assertThat(counts).containsExactly(10, 10, 5);
    }

    @ParameterizedTest(name = "chunk size {0}")
    @ValueSource(ints = {1, 7, 1000})
    void chunksCoverEveryPositionOnce(int size) throws Exception {
        List<Position> sources = new ArrayList<>();
        Map<Position, Integer> copies = new TreeMap<>();
        for (int i = 0; i < 30; i++) {
            Position p = pos(i % 2, 1000 + i / 3, i % 3, i);   // two days, three positions per millisecond
            general(p);
            sources.add(p);
            copies.put(p, 1);
            if (i % 5 == 0) {
                entity("o" + i, p);
            }
        }
        general(sources.get(4));   // redelivered copy
        copies.put(sources.get(4), 2);
        List<Position> noSource = List.of(pos(0, 1, 0, 9_000), pos(1, 1001, 1, 9_001), pos(1, 86_000_000L, 2, 9_002));
        for (Position p : noSource) entity("x" + p.offset(), p);

        List<Segment> segments = planner.segments(TOPIC, D0, END, 1_000);
        assertThat(segments).hasSize(1);
        List<Position> seenSources = new ArrayList<>();
        List<String> seenStored = new ArrayList<>();
        Map<Position, Integer> seenCopies = new TreeMap<>();
        try (ReroutePlanner.PlanHandle plan = planner.plan(segments.getFirst(), List.of("order"), List.of())) {
            assertThat(plan.positionCount()).isEqualTo(30);
            assertThat(plan.planSnapshot()).isPositive();
            ChunkSource source = new ChunkSource(plan);
            Iterator<ReroutePlanner.Chunk> chunks = plan.chunks(size);
            int n = 0;
            while (chunks.hasNext()) {
                ReroutePlanner.Chunk chunk = chunks.next();
                n++;
                ChunkSource.ChunkData data = source.load(chunk);
                assertThat(data.sources()).hasSize(chunk.size());
                data.sources().forEach(s -> {
                    seenSources.add(s.pos());
                    assertThat(s.msg().timestampMs()).isEqualTo(s.pos().kafkaTimestamp().toEpochMilli());
                });
                data.stored().general().forEach((p, rows) -> seenCopies.merge(p, rows.size(), Integer::sum));
                for (Position p : data.stored().entityPositions("order")) {
                    data.stored().entityRows("order", p).forEach(r -> seenStored.add(r.entityId() + "@" + p));
                }
            }
            assertThat(n).isEqualTo((30 + size - 1) / size);
        }
        assertThat(seenSources).containsExactlyElementsOf(new TreeSet<>(sources));
        assertThat(seenCopies).isEqualTo(copies);
        List<String> expectedStored = new ArrayList<>();
        for (int i = 0; i < 30; i += 5) expectedStored.add("o" + i + "@" + sources.get(i));
        for (Position p : noSource) expectedStored.add("x" + p.offset() + "@" + p);
        assertThat(seenStored).containsExactlyInAnyOrderElementsOf(expectedStored);
        assertThat(tempTables()).isEmpty();
    }

    @Test
    void tempTooSmallRefuses() throws Exception {
        for (int i = 0; i < 30; i++) general(pos(0, i, 0, i));
        settings.setTempMax(DataSize.ofBytes(30 * 200 * 2 - 1));   // 30 positions x 200 B x (1 routed type + 1)
        Segment segment = planner.segments(TOPIC, D0, END, 1_000).getFirst();

        assertThatThrownBy(() -> planner.plan(segment, List.of("order"), List.of()))
                .isInstanceOfSatisfying(RerouteFailure.class, f -> assertThat(f.reason()).isEqualTo("temp-too-small"));
        assertThat(tempTables()).isEmpty();

        settings.setTempMax(DataSize.ofBytes(30 * 200 * 2));
        try (ReroutePlanner.PlanHandle plan = planner.plan(segment, List.of("order"), List.of())) {
            assertThat(plan.positionCount()).isEqualTo(30);
        }
    }

    List<String> tempTables() throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = reroute.createStatement();
             ResultSet rs = st.executeQuery("SELECT table_name FROM duckdb_tables() WHERE temporary")) {
            while (rs.next()) out.add(rs.getString(1));
        }
        return out;
    }

    private String setting(String name) throws SQLException {
        try (Statement st = reroute.createStatement(); ResultSet rs = st.executeQuery("SELECT current_setting('" + name + "')")) {
            rs.next();
            return rs.getString(1);
        }
    }

    private void applyTemp() throws Exception {
        java.lang.reflect.Method m = ReroutePlanner.class.getDeclaredMethod("applyTempSettings");
        m.setAccessible(true);
        m.invoke(planner);
    }

    @Test
    void tempSettingsReplaceDuckDbDefaults() throws Exception {
        settings.setTempMax(DataSize.ofMegabytes(64));
        applyTemp();
        assertThat(setting("temp_directory")).isEqualTo(dir.resolve("duckdb-tmp").toAbsolutePath().normalize().toString());
        assertThat(ReroutePlanner.parseSize(setting("max_temp_directory_size"))).isBetween(60L << 20, 68L << 20);
    }

    @Test
    void tempSettingsKeepAnOperatorDirectoryAndALargerSize() throws Exception {
        Path operator = dir.resolve("operator-scratch");
        try (Statement st = reroute.createStatement()) {
            st.execute("SET temp_directory = '" + operator.toString().replace("'", "''") + "'");
            st.execute("SET max_temp_directory_size = '5GiB'");
        }
        settings.setTempMax(DataSize.ofMegabytes(64));
        applyTemp();
        assertThat(setting("temp_directory")).isEqualTo(operator.toString());
        assertThat(ReroutePlanner.parseSize(setting("max_temp_directory_size"))).isGreaterThan(4L << 30);
    }

    @Test
    void tempSettingsRaiseASmallerOperatorSize() throws Exception {
        try (Statement st = reroute.createStatement()) {
            st.execute("SET max_temp_directory_size = '8MiB'");
        }
        settings.setTempMax(DataSize.ofMegabytes(64));
        applyTemp();
        assertThat(ReroutePlanner.parseSize(setting("max_temp_directory_size"))).isBetween(60L << 20, 68L << 20);
    }

    @ParameterizedTest
    @CsvSource(value = {"90% of available disk space,0", "5.0 GiB,5368709120", "1024 bytes,1024", "2 MB,2000000", "garbage,0"})
    void parseSizeReadsDuckDbRenderings(String text, long bytes) {
        assertThat(ReroutePlanner.parseSize(text)).isEqualTo(bytes);
    }
}
