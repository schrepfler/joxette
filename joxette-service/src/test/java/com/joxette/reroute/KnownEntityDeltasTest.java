package com.joxette.reroute;

import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.reroute.ChunkDiff.ChunkChanges;
import com.joxette.reroute.ChunkDiff.Counts;
import com.joxette.reroute.ChunkDiff.EntityDelete;
import com.joxette.reroute.ChunkDiff.EntityInsert;
import com.joxette.reroute.ChunkDiff.EntityKey;
import com.joxette.reroute.KnownEntityDeltas.DeltaResult;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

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
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class KnownEntityDeltasTest {

    static final String TYPE = "order";
    static final String OTHER = "payment";
    static final String TOPIC = "orders.events";
    static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");
    static final Instant PROCESS_START = Instant.parse("2020-01-01T00:00:00Z");

    Connection duckDB;
    Connection rerouteConn;
    KnownEntitiesRepository repo;
    ErasureLedger ledger;
    KnownEntityDeltas deltas;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        DuckDBTestSupport.createEntityTable(duckDB, OTHER);
        rerouteConn = ((DuckDBConnection) duckDB).duplicate();
        repo = new KnownEntitiesRepository(DSL.using(duckDB, SQLDialect.DUCKDB));
        // The process "started" in 2020, so open rebuild rows of these tests are this process's own
        JoxetteProperties props = new JoxetteProperties();
        props.getSecurity().setErasureLedgerKey("k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=");
        ledger = new ErasureLedger(duckDB, props);
        deltas = new KnownEntityDeltas(duckDB, ledger, PROCESS_START);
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

    /**
     * Review S8: a chunk of 1,201 ids of one type, each path crossing the 500-id batch boundary: 300 new ids, 300
     * registered ids gaining two rows, 300 registered ids reaching 0 with a row left (settled at 1, approximate) and 301
     * reaching 0 without rows (deleted). The registry ends as the per-id statements left it, and each path takes at most
     * {@code ceil(ids / 500)} statements.
     */
    @Test
    void aLargeChunkIsWrittenInBatches_withThePerIdResult() throws Exception {
        int n = 300;
        List<EntityDelete> deletes = new ArrayList<>();
        List<EntityInsert> inserts = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            inserts.add(insert(TYPE, "new" + i, i, T0.plusSeconds(i), "n" + i));
        }
        for (int i = 0; i < n; i++) {
            seed(TYPE, "grow" + i, 5);
            inserts.add(insert(TYPE, "grow" + i, 1_000 + i, T0.minusSeconds(10 + i), "older"));
            inserts.add(insert(TYPE, "grow" + i, 2_000 + i, T0.plusSeconds(10 + i), "newer" + i));
        }
        try (Statement st = duckDB.createStatement()) {
            // one row left of each "left" id, in another bucket than its deleted row
            st.execute("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, topic, kafka_offset, "
                    + "kafka_partition, kafka_timestamp, headers) SELECT TIMESTAMPTZ '2026-12-01 10:00:00+00', "
                    + "'left' || i, 77, 'orders.events', 5000 + i, 0, TIMESTAMPTZ '2026-12-01 10:00:00+00', [] "
                    + "FROM range(" + n + ") t(i)");
        }
        for (int i = 0; i < n; i++) {
            seed(TYPE, "left" + i, 1);
            deletes.add(delete(TYPE, "left" + i, 3_000 + i));
        }
        for (int i = 0; i <= n; i++) {
            seed(TYPE, "gone" + i, 1);
            deletes.add(delete(TYPE, "gone" + i, 4_000 + i));
        }
        seed(OTHER, "untouched", 9);
        Map<String, AtomicInteger> statements = new java.util.concurrent.ConcurrentHashMap<>();
        KnownEntityDeltas batched = new KnownEntityDeltas(counting(duckDB, statements), ledger, PROCESS_START);

        DeltaResult result = batched.apply(TOPIC, changes(deletes, inserts), T0, counting(rerouteConn, statements));

        assertThat(result).isEqualTo(new DeltaResult(true, false));
        for (int i = 0; i < n; i++) {
            Row added = row(TYPE, "new" + i);
            assertThat(added).isEqualTo(new Row(1, T0.plusSeconds(i), T0.plusSeconds(i), List.of(TOPIC), "n" + i));
            Row grown = row(TYPE, "grow" + i);
            assertThat(grown).isEqualTo(new Row(7, T0.minusSeconds(10 + i), T0.plusSeconds(10 + i),
                    List.of(TOPIC, "seed"), "newer" + i));
            Row left = row(TYPE, "left" + i);
            assertThat(left).isEqualTo(new Row(1, T0, T0, List.of("seed"), "seed"));
        }
        for (int i = 0; i <= n; i++) assertThat(exists(TYPE, "gone" + i)).as("gone%d", i).isFalse();
        assertThat(registered(TYPE)).hasSize(3 * n);
        assertThat(count(OTHER, "untouched")).isEqualTo(9);

        // 600 inserted ids, 601 delta-only ids, 601 ids at zero: two statements of each kind
        assertThat(statements.getOrDefault("upsert", new AtomicInteger()).get()).isEqualTo(2);
        assertThat(statements.getOrDefault("add", new AtomicInteger()).get()).isEqualTo(2);
        assertThat(statements.getOrDefault("rows", new AtomicInteger()).get()).isEqualTo(2);
        // the ids at zero in id order: batch 1 = gone0..gone300 + 199 "left" ids, batch 2 = the other 101 "left" ids
        assertThat(statements.getOrDefault("settle", new AtomicInteger()).get()).isEqualTo(2);
        assertThat(statements.getOrDefault("delete", new AtomicInteger()).get()).isEqualTo(1);
    }

    /** A connection that counts the known_entities delta statements it prepares, by kind. */
    static Connection counting(Connection target, Map<String, AtomicInteger> counts) {
        return (Connection) java.lang.reflect.Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement") && args != null && args[0] instanceof String sql) {
                        String kind = kind(sql.strip());
                        if (kind != null) counts.computeIfAbsent(kind, k -> new AtomicInteger()).incrementAndGet();
                    }
                    try {
                        return method.invoke(target, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    static String kind(String sql) {
        if (sql.startsWith("INSERT INTO known_entities")) return "upsert";
        if (sql.startsWith("UPDATE known_entities SET message_count = coalesce")) return "add";
        if (sql.startsWith("UPDATE known_entities SET message_count = 1")) return "settle";
        if (sql.startsWith("DELETE FROM known_entities") && sql.contains("message_count <= 0")) return "delete";
        if (sql.contains("FROM lake.main.entity_")) return "rows";
        return null;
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

    /** An ingest increment between the EXISTS (no rows) and the conditional delete keeps the row: approximate. */
    @Test
    void anIngestBetweenTheExistsAndTheDeleteKeepsTheRow() throws Exception {
        seed(TYPE, "x", 1);
        deltas.afterExists(() -> repo.upsertBatch(List.of(new EntityRoute(TYPE, "x", 0, "i", TOPIC)), T0));

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(delete(TYPE, "x", 1)), List.of()), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(true, false));
        assertThat(repo.consecutiveFailures()).isZero();
        assertThat(count(TYPE, "x")).isEqualTo(1);
    }

    /**
     * An unregistered id whose rows the chunk inserts but whose net delta is ≤ 0 (it lost as many rows or more) is added
     * with count 1, since its inserted rows exist: approximate.
     */
    @ParameterizedTest(name = "{0} inserted, {1} deleted")
    @CsvSource({"1, 1", "1, 2"})
    void anUnregisteredIdWithANetDeltaAtOrBelowZeroSettlesAtOne(int inserted, int deleted) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "u", 1, "m", TOPIC, 0, 100, T0, T0, null, new byte[0]);
        List<EntityInsert> inserts = new ArrayList<>();
        for (int i = 0; i < inserted; i++) inserts.add(insert(TYPE, "u", 100 + i, T0, "m"));
        List<EntityDelete> deletes = new ArrayList<>();
        for (int i = 0; i < deleted; i++) deletes.add(delete(TYPE, "u", 200 + i));

        DeltaResult result = deltas.apply(TOPIC, changes(deletes, inserts), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(true, false));
        assertThat(count(TYPE, "u")).isEqualTo(1);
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

    // -------------------------------------------------------------------------
    // Erasures (an erasure finishing after the apply, before or during the deltas)
    // -------------------------------------------------------------------------

    /**
     * Review M1: a GDPR delete that finishes between the chunk's apply and its deltas (ledger row, then the registry
     * row) must not be undone by the delta's upsert: the erased id ends with no registry row, whether it was new in the
     * chunk ({@code a}) or registered before ({@code b}), and the other ids keep theirs. The erasure runs in the
     * {@code beforeWrites} seam, after the locks were released and before the first delta write.
     */
    @ParameterizedTest(name = "erased id {0}")
    @CsvSource({"a", "b"})
    void anIdErasedAfterTheApplyIsNotRegisteredAgain(String erasedId) throws Exception {
        seed(TYPE, "b", 5);
        seed(TYPE, "c", 5);
        deltas.beforeWrites(() -> {
            try {
                ledger.recordErasure(TYPE, erasedId);
                try (PreparedStatement ps = duckDB.prepareStatement(
                        "DELETE FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
                    ps.setString(1, TYPE);
                    ps.setString(2, erasedId);
                    ps.executeUpdate();
                }
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
        ChunkChanges chunk = changes(List.of(), List.of(
                insert(TYPE, "a", 1, T0, "m"), insert(TYPE, "b", 2, T0, "m"), insert(TYPE, "c", 3, T0, "m")));

        DeltaResult result = deltas.apply(TOPIC, chunk, T0, rerouteConn);

        assertThat(result.stale()).isFalse();
        assertThat(registered(TYPE)).doesNotContain(erasedId).contains("c");
        assertThat(count(TYPE, "c")).isEqualTo(6);
    }

    /** The same erasure under another type's id leaves this type's registry row alone (the ledger is per type). */
    @Test
    void anErasureOfAnotherTypeKeepsTheRow() throws Exception {
        ledger.recordErasure(OTHER, "a");

        deltas.apply(TOPIC, changes(List.of(), List.of(insert(TYPE, "a", 1, T0, "m"))), T0, rerouteConn);

        assertThat(registered(TYPE)).containsExactly("a");
    }

    /** A failed ledger check can't confirm the registry: the result is stale. */
    @Test
    void aFailedErasureCheckIsStale() throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("ALTER TABLE entity_erasures RENAME TO entity_erasures_moved");
        }

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(), List.of(insert(TYPE, "a", 1, T0, "m"))), T0,
                rerouteConn);

        assertThat(result.stale()).isTrue();
    }

    List<String> registered(String type) throws SQLException {
        List<String> ids = new ArrayList<>();
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT entity_id FROM known_entities WHERE entity_type = ? ORDER BY entity_id")) {
            ps.setString(1, type);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) ids.add(rs.getString(1));
            }
        }
        return ids;
    }

    @Test
    void anEmptyChunkWritesNothing() throws Exception {
        seed(TYPE, "x", 3);

        DeltaResult result = deltas.apply(TOPIC, changes(List.of(), List.of()), T0, rerouteConn);

        assertThat(result).isEqualTo(new DeltaResult(false, false));
        assertThat(count(TYPE, "x")).isEqualTo(3);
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
