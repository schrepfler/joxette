package com.joxette.reroute;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.reroute.ChunkDiff.ChunkChanges;
import com.joxette.reroute.ChunkDiff.Counts;
import com.joxette.reroute.ChunkDiff.EntityDelete;
import com.joxette.reroute.ChunkDiff.EntityInsert;
import com.joxette.reroute.ChunkDiff.EntityKey;
import com.joxette.reroute.KnownEntityDeltas.DeltaResult;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KnownEntityDeltasTest {

    static final String TYPE = "order";
    static final String OTHER = "payment";
    static final String TOPIC = "orders.events";
    static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");
    static final Instant PROCESS_START = Instant.parse("2020-01-01T00:00:00Z");

    Connection duckDB;
    Connection rerouteConn;
    KnownEntitiesRepository repo;
    KnownEntityDeltas deltas;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        DuckDBTestSupport.createEntityTable(duckDB, OTHER);
        rerouteConn = ((DuckDBConnection) duckDB).duplicate();
        repo = new KnownEntitiesRepository(DSL.using(duckDB, SQLDialect.DUCKDB));
        // The process "started" in 2020, so open rebuild rows of these tests are this process's own
        deltas = new KnownEntityDeltas(duckDB, PROCESS_START);
    }

    @AfterEach
    void tearDown() throws Exception {
        rerouteConn.close();
        duckDB.close();
    }

    // -------------------------------------------------------------------------
    // Counts
    // -------------------------------------------------------------------------

    /**
     * Deltas and ingest upserts on the same ids, from two virtual threads at once: the final counts are exact. Each
     * delta round inserts two rows of {@code a} and deletes one of {@code b}; each ingest round adds one of each.
     */
    @Test
    void countsCommuteWithIngest() throws Exception {
        int rounds = 300;
        long start = 1_000;
        seed(TYPE, "a", start);
        seed(TYPE, "b", start);
        ChunkChanges round = changes(
                List.of(delete(TYPE, "b", 1)),
                List.of(insert(TYPE, "a", 2, T0.plusSeconds(5), "x"), insert(TYPE, "a", 3, T0.plusSeconds(6), "y")));
        List<EntityRoute> ingest = List.of(new EntityRoute(TYPE, "a", 0, "i", TOPIC),
                new EntityRoute(TYPE, "b", 0, "i", TOPIC));

        CountDownLatch go = new CountDownLatch(1);
        try (ExecutorService vts = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Boolean> deltaThread = vts.submit(() -> {
                go.await();
                boolean stale = false;
                for (int i = 0; i < rounds; i++) {
                    stale |= deltas.apply(TOPIC, round, T0, rerouteConn).stale();
                }
                return stale;
            });
            Future<?> ingestThread = vts.submit(() -> {
                go.await();
                for (int i = 0; i < rounds; i++) {
                    repo.upsertBatch(ingest, T0.plusSeconds(i));
                }
                return null;
            });
            go.countDown();
            assertThat(deltaThread.get(60, TimeUnit.SECONDS)).as("no delta write failed").isFalse();
            ingestThread.get(60, TimeUnit.SECONDS);
        }

        assertThat(repo.consecutiveFailures()).isZero();
        assertThat(count(TYPE, "a")).isEqualTo(start + 2L * rounds + rounds);
        assertThat(count(TYPE, "b")).isEqualTo(start - rounds + rounds);
    }

    // -------------------------------------------------------------------------
    // Delete at zero
    // -------------------------------------------------------------------------

    /**
     * A count reaching zero or below while rows of the id are left (here in a bucket other than the deleted row's: the
     * EXISTS is unpruned) is set to 1 and the result is approximate.
     */
    @ParameterizedTest(name = "count {0}, {1} deleted rows")
    @CsvSource({"1, 1", "0, 1", "2, 5"})
    void zeroWithRowsLeftIsApproximate(long stored, int deletedRows) throws Exception {
        seed(TYPE, "x", stored);
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "x", 77, null, TOPIC, 0, 900, T0, T0, null, new byte[0]);
        List<EntityDelete> deletes = new ArrayList<>();
        for (int i = 0; i < deletedRows; i++) deletes.add(delete(TYPE, "x", i));

        DeltaResult result = deltas.apply(TOPIC, changes(deletes, List.of()), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(true, false));
        assertThat(count(TYPE, "x")).isEqualTo(1);
    }

    @ParameterizedTest(name = "count {0}, {1} deleted rows")
    @CsvSource({"1, 1", "0, 1", "2, 5"})
    void zeroWithoutRowsDeletes(long stored, int deletedRows) throws Exception {
        seed(TYPE, "x", stored);
        seed(TYPE, "kept", 4);
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "kept", 3, null, TOPIC, 0, 901, T0, T0, null, new byte[0]);
        List<EntityDelete> deletes = new ArrayList<>();
        for (int i = 0; i < deletedRows; i++) deletes.add(delete(TYPE, "x", i));

        DeltaResult result = deltas.apply(TOPIC, changes(deletes, List.of()), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(false, false));
        assertThat(exists(TYPE, "x")).isFalse();
        assertThat(count(TYPE, "kept")).isEqualTo(4);
    }

    /** An id that lost rows but not all of them keeps bounds that may now be wider than its rows: approximate. */
    @Test
    void anIdThatLostSomeRowsIsApproximate() throws Exception {
        seed(TYPE, "x", 5);

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(delete(TYPE, "x", 1)), List.of()), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(true, false));
        assertThat(count(TYPE, "x")).isEqualTo(4);
    }

    // -------------------------------------------------------------------------
    // Bounds
    // -------------------------------------------------------------------------

    @Test
    void insertsOnlyWidenBounds_addTheTopic_andTakeTheNewestMessageType() throws Exception {
        seed(TYPE, "x", 3); // first_seen = last_seen = T0, topic "seed", message type "seed"
        ChunkChanges c = changes(List.of(), List.of(
                insert(TYPE, "x", 1, T0.minusSeconds(60), "older"),
                insert(TYPE, "x", 2, T0.plusSeconds(60), "newest"),
                insert(TYPE, "x", 3, T0.plusSeconds(30), "middle")));

        DeltaResult result = deltas.apply(TOPIC, c, T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(false, false));
        Row row = row(TYPE, "x");
        assertThat(row.count()).isEqualTo(6);
        assertThat(row.firstSeen()).isEqualTo(T0.minusSeconds(60));
        assertThat(row.lastSeen()).isEqualTo(T0.plusSeconds(60));
        assertThat(row.topics()).containsExactlyInAnyOrder("seed", TOPIC);
        assertThat(row.lastMessageType()).isEqualTo("newest");
    }

    @Test
    void insertsOlderThanLastSeenNeverLowerIt_norTheMessageType() throws Exception {
        seed(TYPE, "x", 3);

        deltas.apply(TOPIC, changes(List.of(), List.of(insert(TYPE, "x", 1, T0.minusSeconds(60), "older"))), T0,
                rerouteConn);

        Row row = row(TYPE, "x");
        assertThat(row.lastSeen()).isEqualTo(T0);
        assertThat(row.lastMessageType()).isEqualTo("seed");
        assertThat(row.firstSeen()).isEqualTo(T0.minusSeconds(60));
    }

    @Test
    void aNewIdIsAdded() throws Exception {
        deltas.apply(TOPIC, changes(List.of(), List.of(insert(OTHER, "n", 1, T0, "m"))), T0, rerouteConn);

        Row row = row(OTHER, "n");
        assertThat(row.count()).isEqualTo(1);
        assertThat(row.firstSeen()).isEqualTo(T0);
        assertThat(row.lastSeen()).isEqualTo(T0);
        assertThat(row.topics()).containsExactly(TOPIC);
        assertThat(row.lastMessageType()).isEqualTo("m");
    }

    /** An id that moved within the chunk (one row deleted, one inserted: delta 0) still has its bounds widened. */
    @Test
    void aZeroDeltaWithInsertsStillWidensBounds() throws Exception {
        seed(TYPE, "x", 2);
        ChunkChanges c = changes(List.of(delete(TYPE, "x", 1)), List.of(insert(TYPE, "x", 2, T0.plusSeconds(9), "z")));

        deltas.apply(TOPIC, c, T0, rerouteConn);

        Row row = row(TYPE, "x");
        assertThat(row.count()).isEqualTo(2);
        assertThat(row.lastSeen()).isEqualTo(T0.plusSeconds(9));
    }

    // -------------------------------------------------------------------------
    // Overlapping rebuilds, failures
    // -------------------------------------------------------------------------

    /**
     * A rebuild overlaps when it was running at any moment from {@code since} to the deltas' end: unfinished, or
     * finished at or after {@code since}. Offsets are seconds relative to {@code since}; an empty finish is unfinished.
     */
    @ParameterizedTest(name = "started {0}, finished {1} -> approximate {2}")
    @CsvSource({
            "-20, -10, false",
            "-20,    , true",
            "-20,   5, true",
            "  5,  10, true",
            "  5,    , true"})
    void anOverlappingRebuildMakesTheResultApproximate(int startedOffset, Integer finishedOffset, boolean approximate)
            throws Exception {
        Instant since = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS).minusSeconds(30);
        try (PreparedStatement ps = duckDB.prepareStatement(
                "INSERT INTO known_entities_rebuilds (started_at, finished_at) VALUES (?, ?)")) {
            ps.setObject(1, utc(since.plusSeconds(startedOffset)));
            ps.setObject(2, finishedOffset == null ? null : utc(since.plusSeconds(finishedOffset)));
            ps.executeUpdate();
        }

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(), List.of(insert(TYPE, "x", 1, T0, "m"))), since,
                rerouteConn);

        assertThat(result.approximate()).isEqualTo(approximate);
    }

    /** A rebuild row left open by an earlier process (started before this process) is dead, not running. */
    @Test
    void anOpenRebuildOfAnEarlierProcessDoesNotOverlap() throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("INSERT INTO known_entities_rebuilds (started_at) VALUES (TIMESTAMPTZ '2001-01-01 00:00:00+00')");
        }

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(), List.of(insert(TYPE, "x", 1, T0, "m"))),
                Instant.now(), rerouteConn);

        assertThat(result.approximate()).isFalse();
    }

    @Test
    void aFailedDeltaWriteIsStale_andTheConnectionStaysUsable() throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("ALTER TABLE known_entities RENAME TO known_entities_moved");
        }

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(), List.of(insert(TYPE, "x", 1, T0, "m"))), T0,
                rerouteConn);

        assertThat(result.stale()).isTrue();
        try (Statement st = duckDB.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
            assertThat(rs.next()).isTrue();
        }
    }

    @Test
    void anEmptyChunkWritesNothing() throws Exception {
        seed(TYPE, "x", 3);

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(), List.of()), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(false, false));
        assertThat(count(TYPE, "x")).isEqualTo(3);
    }

    // -------------------------------------------------------------------------
    // Per-type rebuild
    // -------------------------------------------------------------------------

    @Test
    void rebuildForTypesTouchesOnlyThem(@TempDir Path tempDir) throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(tempDir.resolve("joxette.ducklake").toString());
        ConfigRepository config = new ConfigRepository(duckDB, props);
        config.upsertEntityType(TYPE, 16);
        config.upsertEntityType(OTHER, 16);
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        CompactionLockManager locks = new CompactionLockManager(duckDB, props, DuckDBTestSupport.newInstanceRegistry(duckDB));
        DuckLakeWriteChannel writeChannel = new DuckLakeWriteChannel(duckDB, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        writeChannel.start();
        try {
            CassetteLifecycleService service = new CassetteLifecycleService(duckDB, props, config, Optional.empty(),
                    coordinator, new ObjectMapper(), locks, writeChannel, new EntityIndexScrubService(duckDB, locks));
            ErasureLedger ledger = new ErasureLedger(duckDB, props);
            ledger.initialize();
            service.setErasureLedger(ledger);

            // order: o1 has three rows from two topics; the registry is wrong about it and knows a stale id
            DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "created", TOPIC, 0, 1, T0, T0, null, new byte[0]);
            DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "paid", "payments.events", 0, 2,
                    T0.plusSeconds(10), T0.plusSeconds(10), null, new byte[0]);
            DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "shipped", TOPIC, 0, 3,
                    T0.plusSeconds(20), T0.plusSeconds(20), null, new byte[0]);
            seed(TYPE, "o1", 99);
            seed(TYPE, "stale", 7);
            // payment: the registry disagrees with the lake, and must stay as it is
            DuckDBTestSupport.insertEntityRow(duckDB, OTHER, "p1", 2, "m", TOPIC, 0, 4, T0, T0, null, new byte[0]);
            seed(OTHER, "p1", 42);
            seed(OTHER, "ghost", 5);

            long rebuilt = service.rebuildKnownEntities(Set.of(TYPE));

            assertThat(rebuilt).isEqualTo(1);
            Row o1 = row(TYPE, "o1");
            assertThat(o1.count()).isEqualTo(3);
            assertThat(o1.firstSeen()).isEqualTo(T0);
            assertThat(o1.lastSeen()).isEqualTo(T0.plusSeconds(20));
            assertThat(o1.topics()).containsExactlyInAnyOrder(TOPIC, "payments.events");
            assertThat(o1.lastMessageType()).isEqualTo("shipped");
            assertThat(exists(TYPE, "stale")).isFalse();
            assertThat(count(OTHER, "p1")).isEqualTo(42);
            assertThat(count(OTHER, "ghost")).isEqualTo(5);
            assertThat(row(OTHER, "p1").topics()).containsExactly("seed");
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")) {
                rs.next();
                assertThat(rs.getLong(1)).as("the rebuild is recorded").isEqualTo(1);
            }
        } finally {
            writeChannel.stop();
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    record Row(long count, Instant firstSeen, Instant lastSeen, List<String> topics, String lastMessageType) {}

    static OffsetDateTime utc(Instant i) {
        return OffsetDateTime.ofInstant(i, ZoneOffset.UTC);
    }

    static Position pos(long offset) {
        return new Position(0, offset, T0.plusSeconds(offset));
    }

    static EntityDelete delete(String type, String id, long offset) {
        return new EntityDelete(type, pos(offset), id, 1, T0);
    }

    static EntityInsert insert(String type, String id, long offset, Instant recordedAt, String messageType) {
        return new EntityInsert(type, pos(offset), id, 1, messageType, null, recordedAt);
    }

    /** {@link ChunkChanges} as ChunkDiff builds them: deltas are +inserted − deleted per key, zeros left out. */
    static ChunkChanges changes(List<EntityDelete> deletes, List<EntityInsert> inserts) {
        Map<EntityKey, Long> d = new java.util.TreeMap<>(
                java.util.Comparator.comparing(EntityKey::type).thenComparing(EntityKey::entityId));
        deletes.forEach(x -> d.merge(new EntityKey(x.type(), x.entityId()), -1L, Long::sum));
        inserts.forEach(x -> d.merge(new EntityKey(x.type(), x.entityId()), 1L, Long::sum));
        d.values().removeIf(v -> v == 0);
        return new ChunkChanges(deletes, inserts, List.of(), List.of(), d, Counts.ZERO);
    }

    void seed(String type, String id, long count) throws SQLException {
        try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO known_entities (entity_type, entity_id, "
                + "first_seen, last_seen, message_count, source_topics, last_message_type) VALUES (?, ?, ?, ?, ?, ['seed'], 'seed')")) {
            ps.setString(1, type);
            ps.setString(2, id);
            ps.setObject(3, utc(T0));
            ps.setObject(4, utc(T0));
            ps.setLong(5, count);
            ps.executeUpdate();
        }
    }

    boolean exists(String type, String id) throws SQLException {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT 1 FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
            ps.setString(1, type);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    long count(String type, String id) throws SQLException {
        return row(type, id).count();
    }

    Row row(String type, String id) throws SQLException {
        try (PreparedStatement ps = duckDB.prepareStatement("SELECT message_count, first_seen, last_seen, source_topics, "
                + "last_message_type FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
            ps.setString(1, type);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("known_entities row %s/%s", type, id).isTrue();
                Array topics = rs.getArray(4);
                List<String> list = topics == null ? List.of()
                        : Arrays.stream((Object[]) topics.getArray()).map(String::valueOf).toList();
                return new Row(rs.getLong(1), rs.getObject(2, OffsetDateTime.class).toInstant(),
                        rs.getObject(3, OffsetDateTime.class).toInstant(), new ArrayList<>(new TreeSet<>(list)),
                        rs.getString(5));
            }
        }
    }
}
