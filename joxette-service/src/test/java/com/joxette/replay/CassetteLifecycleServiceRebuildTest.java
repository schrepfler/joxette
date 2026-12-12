package com.joxette.replay;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.replay.CassetteLifecycleService.RebuildResult;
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
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** The per-type {@code known_entities} rebuild a whole-topic re-route job ends with. */
class CassetteLifecycleServiceRebuildTest {

    static final String TYPE = "order";
    static final String OTHER = "payment";
    static final String TOPIC = "orders.events";
    static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");

    @TempDir
    Path tempDir;

    Connection duckDB;
    Connection rerouteConn;
    DuckLakeWriteChannel writeChannel;
    CassetteLifecycleService service;
    KnownEntitiesRepository repo;
    ErasureLedger ledger;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        DuckDBTestSupport.createEntityTable(duckDB, OTHER);
        rerouteConn = ((DuckDBConnection) duckDB).duplicate();
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(tempDir.resolve("joxette.ducklake").toString());
        ConfigRepository config = new ConfigRepository(duckDB, props);
        config.upsertEntityType(TYPE, 16);
        config.upsertEntityType(OTHER, 16);
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        CompactionLockManager locks = new CompactionLockManager(duckDB, props, DuckDBTestSupport.newInstanceRegistry(duckDB));
        writeChannel = new DuckLakeWriteChannel(duckDB, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        writeChannel.start();
        service = new CassetteLifecycleService(duckDB, props, config, Optional.empty(), coordinator, new ObjectMapper(),
                locks, writeChannel, new EntityIndexScrubService(duckDB, locks));
        ledger = new ErasureLedger(duckDB, props);
        ledger.initialize();
        service.setErasureLedger(ledger);
        repo = new KnownEntitiesRepository(DSL.using(duckDB, SQLDialect.DUCKDB));
    }

    @AfterEach
    void tearDown() throws Exception {
        writeChannel.stop();
        rerouteConn.close();
        duckDB.close();
    }

    @Test
    void rebuildForTypesTouchesOnlyThem() throws Exception {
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

        RebuildResult result = service.rebuildKnownEntities(Set.of(TYPE), rerouteConn);

        assertThat(result).isEqualTo(new RebuildResult(1, true));
        assertThat(count(TYPE, "o1")).isEqualTo(3);
        assertThat(timestamp(TYPE, "o1", "first_seen")).isEqualTo(T0);
        assertThat(timestamp(TYPE, "o1", "last_seen")).isEqualTo(T0.plusSeconds(20));
        assertThat(topics(TYPE, "o1")).containsExactly(TOPIC, "payments.events");
        assertThat(lastMessageType(TYPE, "o1")).isEqualTo("shipped");
        assertThat(exists(TYPE, "stale")).isFalse();
        assertThat(count(OTHER, "p1")).isEqualTo(42);
        assertThat(count(OTHER, "ghost")).isEqualTo(5);
        assertThat(topics(OTHER, "p1")).containsExactly("seed");
        assertThat(scalar("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL"))
                .as("the rebuild is recorded").isEqualTo(1);
        assertThat(scalar("SELECT count(*) FROM duckdb_tables() WHERE table_name = '"
                + CassetteLifecycleService.REBUILD_SCRATCH + "'")).as("the scratch table is dropped").isZero();
    }

    /**
     * Ingest stamps one recorded_at per batch and leaves the batch's last message type, which within a partition is
     * the highest offset's (whatever its producer timestamp). Ties on recorded_at must not be broken by scan order.
     */
    @ParameterizedTest(name = "inserted in offset order {0}")
    @ValueSource(strings = {"123", "213", "321", "312"})
    void lastMessageTypeOfOneBatchIsTheHighestOffsets(String order) throws Exception {
        String[] types = {null, "created", "paid", "shipped"};
        for (char c : order.toCharArray()) {
            int offset = c - '0';
            // offset 3 carries the oldest producer timestamp: ingest order is offset order, not timestamp order
            DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, types[offset], TOPIC, 0, offset,
                    T0.plusSeconds(10L * (4 - offset)), T0, null, new byte[0]);
        }

        service.rebuildKnownEntities(Set.of(TYPE), rerouteConn);

        assertThat(lastMessageType(TYPE, "o1")).isEqualTo("shipped");
        assertThat(count(TYPE, "o1")).isEqualTo(3);
    }

    @Test
    void anEmptySetDoesNothing() throws Exception {
        seed(TYPE, "o1", 9);

        assertThat(service.rebuildKnownEntities(Set.of(), rerouteConn)).isEqualTo(new RebuildResult(0, false));

        assertThat(count(TYPE, "o1")).isEqualTo(9);
        assertThat(scalar("SELECT count(*) FROM known_entities_rebuilds")).isZero();
    }

    /**
     * A GDPR erasure (the real path: ledger row, lake delete, registry delete) between the scan and the swap: the erased
     * id stays out of the registry; the type's other ids are rebuilt. Also when the id had been erased before the
     * rebuild (re-recorded since), so its ledger row predates the scan until the new erasure refreshes it.
     */
    @ParameterizedTest(name = "erased before the rebuild too: {0}")
    @ValueSource(booleans = {false, true})
    void anErasureBetweenTheScanAndTheSwapIsNotUndone(boolean erasedBefore) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "m", TOPIC, 0, 1, T0, T0, null, new byte[0]);
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o2", 2, "m", TOPIC, 0, 2, T0, T0, null, new byte[0]);
        seed(TYPE, "o2", 1);
        if (erasedBefore) {
            ledger.recordErasure(TYPE, "o2");
            try (Statement st = duckDB.createStatement()) {
                st.execute("UPDATE entity_erasures SET erased_at = TIMESTAMPTZ '2020-01-01 00:00:00+00'");
            }
        }
        service.afterRebuildScan(() -> {
            try {
                service.deleteEntityFromCassette(TYPE, "o2");
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });

        RebuildResult result = service.rebuildKnownEntities(Set.of(TYPE), rerouteConn);

        assertThat(exists(TYPE, "o2")).as("the erased id").isFalse();
        assertThat(count(TYPE, "o1")).isEqualTo(1);
        assertThat(result).isEqualTo(new RebuildResult(1, true));
    }

    /**
     * An erasure whose ledger row was written before the rebuild started, and whose lake and registry deletes land
     * between the scan and the swap (its locks and drain wait can take seconds): the erased id stays out.
     */
    @Test
    void anErasureRecordedBeforeTheScanAndDeletingAfterItIsNotUndone() throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "m", TOPIC, 0, 1, T0, T0, null, new byte[0]);
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o2", 2, "m", TOPIC, 0, 2, T0, T0, null, new byte[0]);
        seed(TYPE, "o2", 1);
        ledger.recordErasure(TYPE, "o2");
        service.afterRebuildScan(() -> {
            try (Statement st = duckDB.createStatement()) {
                st.execute("DELETE FROM lake.main.entity_" + TYPE + " WHERE entity_id = 'o2'");
                st.execute("DELETE FROM known_entities WHERE entity_type = '" + TYPE + "' AND entity_id = 'o2'");
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });

        RebuildResult result = service.rebuildKnownEntities(Set.of(TYPE), rerouteConn);

        assertThat(exists(TYPE, "o2")).as("the erased id").isFalse();
        assertThat(count(TYPE, "o1")).isEqualTo(1);
        assertThat(result).isEqualTo(new RebuildResult(1, true));
    }

    /** A type with no entity_type_configs row, before and after the scan, is rebuilt. */
    @Test
    void aTypeWithoutAConfigRowIsRebuilt() throws Exception {
        DuckDBTestSupport.createEntityTable(duckDB, "misc");
        DuckDBTestSupport.insertEntityRow(duckDB, "misc", "m1", 1, "m", TOPIC, 0, 1, T0, T0, null, new byte[0]);
        seed("misc", "m1", 50);
        seed("misc", "gone", 3);

        RebuildResult result = service.rebuildKnownEntities(Set.of("misc"), rerouteConn);

        assertThat(result).isEqualTo(new RebuildResult(1, true));
        assertThat(count("misc", "m1")).isEqualTo(1);
        assertThat(exists("misc", "gone")).isFalse();
    }

    /** A type truncated, or deleted and re-created, between the scan and the swap keeps its registry rows as they are. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"truncated", "re-created"})
    void aTypeChangedBetweenTheScanAndTheSwapIsNotSwapped(String change) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "m", TOPIC, 0, 1, T0, T0, null, new byte[0]);
        DuckDBTestSupport.insertEntityRow(duckDB, OTHER, "p1", 2, "m", TOPIC, 0, 2, T0, T0, null, new byte[0]);
        seed(TYPE, "o1", 99);
        seed(TYPE, "stale", 7);
        seed(OTHER, "p1", 42);
        service.afterRebuildScan(() -> {
            try (Statement st = duckDB.createStatement()) {
                if (change.equals("truncated")) {
                    ledger.recordTruncation(TYPE, Instant.now());
                } else {
                    st.execute("UPDATE entity_type_configs SET created_at = now() + INTERVAL 1 SECOND "
                            + "WHERE entity_type = '" + TYPE + "'");
                }
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });

        RebuildResult result = service.rebuildKnownEntities(Set.of(TYPE, OTHER), rerouteConn);

        assertThat(count(TYPE, "o1")).isEqualTo(99);
        assertThat(count(TYPE, "stale")).isEqualTo(7);
        assertThat(count(OTHER, "p1")).as("the other type is rebuilt").isEqualTo(1);
        assertThat(result).isEqualTo(new RebuildResult(1, true));
    }

    /** While the scan holds the reroute connection, ingest's upsert on the shared connection still completes. */
    @Test
    void theScanDoesNotHoldTheSharedMonitor() throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "o1", 1, "created", TOPIC, 0, 1, T0, T0, null, new byte[0]);
        CountDownLatch inScan = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        service.afterRebuildScan(() -> {
            inScan.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        CompletableFuture<RebuildResult> rebuild = CompletableFuture.supplyAsync(() -> {
            try {
                return service.rebuildKnownEntities(Set.of(TYPE), rerouteConn);
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        }, Thread.ofVirtual()::start);
        try {
            assertThat(inScan.await(30, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> ingest = CompletableFuture.runAsync(
                    () -> repo.upsertBatch(List.of(new EntityRoute(OTHER, "p9", 0, "m", TOPIC)), T0),
                    Thread.ofVirtual()::start);
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(ingest).isCompleted());
            assertThat(rebuild).isNotDone();
            assertThat(repo.consecutiveFailures()).isZero();
        } finally {
            release.countDown();
        }
        assertThat(rebuild.get(30, TimeUnit.SECONDS)).isEqualTo(new RebuildResult(1, true));
        assertThat(count(OTHER, "p9")).isEqualTo(1);
    }

    // -------------------------------------------------------------------------

    void seed(String type, String id, long count) throws SQLException {
        try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO known_entities (entity_type, entity_id, "
                + "first_seen, last_seen, message_count, source_topics, last_message_type) VALUES (?, ?, ?, ?, ?, ['seed'], 'seed')")) {
            ps.setString(1, type);
            ps.setString(2, id);
            ps.setObject(3, OffsetDateTime.ofInstant(T0, ZoneOffset.UTC));
            ps.setObject(4, OffsetDateTime.ofInstant(T0, ZoneOffset.UTC));
            ps.setLong(5, count);
            ps.executeUpdate();
        }
    }

    long scalar(String sql) throws SQLException {
        try (Statement st = duckDB.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    boolean exists(String type, String id) throws SQLException {
        return column(type, id, "1") != null;
    }

    long count(String type, String id) throws SQLException {
        return ((Number) column(type, id, "message_count")).longValue();
    }

    Instant timestamp(String type, String id, String col) throws SQLException {
        return ((OffsetDateTime) column(type, id, col + "::TIMESTAMPTZ")).toInstant();
    }

    String lastMessageType(String type, String id) throws SQLException {
        return (String) column(type, id, "last_message_type");
    }

    List<String> topics(String type, String id) throws SQLException {
        Array a = (Array) column(type, id, "source_topics");
        return Arrays.stream((Object[]) a.getArray()).map(String::valueOf).toList();
    }

    private Object column(String type, String id, String expr) throws SQLException {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT " + expr + " FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
            ps.setString(1, type);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                return expr.endsWith("TIMESTAMPTZ") ? rs.getObject(1, OffsetDateTime.class) : rs.getObject(1);
            }
        }
    }
}
