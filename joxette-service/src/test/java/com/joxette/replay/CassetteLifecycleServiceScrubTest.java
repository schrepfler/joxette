package com.joxette.replay;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.support.SqlRecordingConnection;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Spec 8.3, task C3b on a real DuckLake catalog: a GDPR entity delete clears {@code metadata} on the general rows of the
 * deleted entity rows, in the same lake transaction as the delete, and nothing else.
 */
class CassetteLifecycleServiceScrubTest {

    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\",\"payment\":\"VARCHAR\"},\"stamp\":\"VARCHAR\"}";
    static final Instant T0 = Instant.parse("2026-11-01T10:00:00Z");
    static final String ORDERS = "Shop.Orders-v1";          // general_shop_orders_v1
    static final String AUDIT = "shop.audit";               // entity_only: no general table

    @TempDir
    Path dir;

    Connection conn;
    SqlRecordingConnection recording;
    CompactionLockManager locks;
    DuckLakeWriteChannel writeChannel;
    SimpleMeterRegistry meters;
    CassetteLifecycleService service;

    void open(int inliningRowLimit) throws SQLException {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', " + inliningRowLimit + ")");
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_shop_orders_v1", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_payment", "VARIANT"));
        }
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        recording = SqlRecordingConnection.wrap(conn);
        locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        meters = new SimpleMeterRegistry();
        writeChannel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), new JoxetteMetrics(meters));
        writeChannel.start();
        service = new CassetteLifecycleService(recording.connection(), props, new ConfigRepository(conn, props),
                Optional.empty(), null, new ObjectMapper(), locks, writeChannel);
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (writeChannel != null) writeChannel.stop();
        if (conn != null) conn.close();
    }

    /** A general row of {@link #ORDERS} with metadata {@code entities} (null for an unindexed row), plus its entity rows. */
    void message(long offset, String entitiesJson, String... typeIdPairs) throws SQLException {
        Instant ts = T0.plus(Duration.ofDays(offset));   // a day apart: several partitions
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_shop_orders_v1"
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers)"
                + " VALUES (?, ?, 0, ?, NULL, NULL, from_json(?, '" + SCHEMA + "')::VARIANT, [])")) {
            ps.setTimestamp(1, Timestamp.from(ts));
            ps.setLong(2, offset);
            ps.setTimestamp(3, Timestamp.from(ts));
            ps.setString(4, entitiesJson == null ? null : "{\"entities\":" + entitiesJson + ",\"stamp\":\"s1\"}");
            ps.executeUpdate();
        }
        for (int i = 0; i < typeIdPairs.length; i += 2) entityRow(typeIdPairs[i], typeIdPairs[i + 1], ORDERS, offset, ts);
    }

    void entityRow(String type, String id, String topic, long offset, Instant ts) throws SQLException {
        DuckDBTestSupport.insertEntityRow(conn, type, id, MessageRouter.computeBucket(type, id, 16), null, topic, 0, offset,
                ts, ts, null, null);
    }

    void knownEntity(String type, String id) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO known_entities (entity_type, entity_id, first_seen,"
                + " last_seen, message_count, source_topics) VALUES (?, ?, now(), now(), 1, ['t'])")) {
            ps.setString(1, type);
            ps.setString(2, id);
            ps.executeUpdate();
        }
    }

    /** offset → metadata as text (null when NULL), every general row. */
    Map<Long, String> generalMetadata() throws SQLException {
        Map<Long, String> out = new LinkedHashMap<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_offset, CAST(metadata AS VARCHAR) FROM"
                     + " lake.main.general_shop_orders_v1 ORDER BY kafka_offset")) {
            while (rs.next()) out.put(rs.getLong(1), rs.getString(2));
        }
        return out;
    }

    long count(String sql, String... params) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setString(i + 1, params[i]);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    void fixture() throws SQLException {
        message(1, "{\"order\":\"o-1\"}", "order", "o-1");
        message(2, "{\"order\":\"o-2\"}", "order", "o-2");
        message(3, "{\"order\":\"o-1\",\"payment\":\"p-1\"}", "order", "o-1", "payment", "p-1");
        message(4, "{\"order\":\"o-2\",\"payment\":\"p-1\"}", "order", "o-2", "payment", "p-1");
        message(5, null, "order", "o-1");                          // written before the index: nothing to scrub
        message(6, "{\"order\":\"o-1\"}", "order", "o-1");
        message(6, "{\"order\":\"o-1\"}");                          // a redelivered copy of offset 6
        entityRow("order", "o-1", AUDIT, 7, T0);                    // entity_only topic: no general row
        knownEntity("order", "o-1");
        knownEntity("order", "o-2");
    }

    @ParameterizedTest(name = "inlining row limit {0}")
    @ValueSource(ints = {0, 2000})
    void gdprDelete_clearsTheErasedIdsGeneralRows_andLeavesEveryOtherRowAlone(int inliningRowLimit) throws Exception {
        open(inliningRowLimit);
        fixture();
        Map<Long, String> before = generalMetadata();

        long deleted = service.deleteEntityFromCassette("order", "o-1");

        assertThat(deleted).as("5 entity rows + 1 known_entities row").isEqualTo(6);
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-2'")).isEqualTo(2);
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment")).isEqualTo(2);
        assertThat(count("SELECT count(*) FROM known_entities WHERE entity_id = ?", "o-2")).isOne();
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1")).as("no general row is deleted")
                .isEqualTo(7);
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1 WHERE metadata IS NOT NULL"
                + " AND CAST(metadata.entities.order AS VARCHAR) = 'o-1'")).as("the erased id is not findable").isZero();
        Map<Long, String> after = generalMetadata();
        assertThat(after).containsEntry(1L, null).containsEntry(3L, null).containsEntry(5L, null).containsEntry(6L, null)
                .containsEntry(2L, before.get(2L)).containsEntry(4L, before.get(4L));
        assertThat(before.get(4L)).contains("o-2", "p-1");
    }

    // ------------------------------------------------------------------ the other entity tables (task C4 prerequisite)

    /**
     * As the recorder writes them: every entity row of {@link #ORDERS} carries its message's general row's metadata
     * (spec 5.6). Copies of one message share it.
     */
    void mirrorMetadataToEntityRows() throws SQLException {
        for (String type : List.of("order", "payment")) {
            try (PreparedStatement ps = conn.prepareStatement("UPDATE lake.main.entity_" + type + " e SET metadata ="
                    + " g.metadata FROM lake.main.general_shop_orders_v1 g WHERE e.topic = ?"
                    + " AND e.kafka_partition = g.kafka_partition AND e.kafka_offset = g.kafka_offset")) {
                ps.setString(1, ORDERS);
                ps.executeUpdate();
            }
        }
    }

    /** offset → metadata as text of {@code type}'s rows of {@code topic}. */
    Map<Long, String> entityMetadata(String type, String topic) throws SQLException {
        Map<Long, String> out = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT kafka_offset, CAST(metadata AS VARCHAR) FROM"
                + " lake.main.entity_" + type + " WHERE topic = ? ORDER BY kafka_offset")) {
            ps.setString(1, topic);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) out.put(rs.getLong(1), rs.getString(2));
            }
        }
        return out;
    }

    /** The fixture with mirrored metadata, plus a payment row of another topic at offset 3 (same partition). */
    void fixtureWithEntityMetadata() throws SQLException {
        fixture();
        mirrorMetadataToEntityRows();
        entityRow("payment", "p-1", AUDIT, 3, T0.plus(Duration.ofDays(3)));
        try (Statement st = conn.createStatement()) {
            st.execute("UPDATE lake.main.entity_payment SET metadata = from_json('{\"entities\":{\"payment\":\"p-1\"},"
                    + "\"stamp\":\"s1\"}', '" + SCHEMA + "')::VARIANT WHERE topic = '" + AUDIT + "'");
        }
    }

    /**
     * Spec 8.3 (C4): entity lanes read a message's general row in arm I and its entity rows in arm F by their own
     * stamps, so a message routed to two types must lose its metadata in both tables when one type's id is erased.
     */
    @ParameterizedTest(name = "inlining row limit {0}")
    @ValueSource(ints = {0, 2000})
    void gdprDelete_alsoClearsTheErasedMessagesRowsInTheOtherEntityTables(int inliningRowLimit) throws Exception {
        open(inliningRowLimit);
        fixtureWithEntityMetadata();
        Map<Long, String> payments = entityMetadata("payment", ORDERS);
        Map<Long, String> orders = entityMetadata("order", ORDERS);
        assertThat(payments.get(3L)).contains("o-1", "p-1");

        service.deleteEntityFromCassette("order", "o-1");

        assertThat(entityMetadata("payment", ORDERS)).as("offset 3 named o-1; offset 4 did not")
                .containsEntry(3L, null).containsEntry(4L, payments.get(4L));
        assertThat(entityMetadata("payment", AUDIT).get(3L)).as("another topic's offset 3 is another message")
                .contains("p-1");
        assertThat(entityMetadata("order", ORDERS)).as("o-2's rows keep theirs")
                .containsEntry(2L, orders.get(2L)).containsEntry(4L, orders.get(4L));
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment")).as("nothing is deleted there").isEqualTo(3);
        String paymentTarget = CompactionLockManager.targetForEntityType("payment");
        assertThat(locks.tryAcquireExclusive(paymentTarget)).as("its lock was released").isTrue();
        locks.releaseExclusive(paymentTarget);
    }

    @Test
    void isRefusedWhileCompactionHoldsAnotherEntityTableItWouldScrub() throws Exception {
        open(2000);
        fixtureWithEntityMetadata();
        Map<Long, String> payments = entityMetadata("payment", ORDERS);
        String target = CompactionLockManager.targetForEntityType("payment");
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1")).isInstanceOf(ConflictException.class)
                    .hasMessageContaining(target);
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(5);
        assertThat(entityMetadata("payment", ORDERS)).isEqualTo(payments);
        assertThat(generalMetadata().get(3L)).contains("o-1");
        for (String held : List.of(CompactionLockManager.targetForEntityType("order"),
                CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow())) {
            assertThat(locks.tryAcquireExclusive(held)).as("%s released", held).isTrue();
            locks.releaseExclusive(held);
        }

        assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
        assertThat(entityMetadata("payment", ORDERS)).containsEntry(3L, null);
    }

    /** Only the types holding a copy of an erased message are locked: compaction elsewhere doesn't block the delete. */
    @Test
    void anEntityTypeWithoutCopiesOfTheErasedMessages_isNeitherLockedNorTouched() throws Exception {
        open(2000);
        fixtureWithEntityMetadata();
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_customer", "VARIANT"));
        }
        entityRow("customer", "c-1", ORDERS, 2, T0.plus(Duration.ofDays(2)));   // o-2's message, not o-1's
        String customer = CompactionLockManager.targetForEntityType("customer");
        assertThat(locks.tryAcquireExclusive(customer)).isTrue();
        try {
            assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
        } finally {
            locks.releaseExclusive(customer);
        }
        assertThat(entityMetadata("payment", ORDERS)).containsEntry(3L, null);
    }

    /** Inside the transaction an entity table with copies that the delete holds no lock for is refused, unchanged. */
    @Test
    void theEntityScrubRefusesAnEntityTableItHoldsNoLockFor() throws Exception {
        open(2000);
        fixtureWithEntityMetadata();
        Map<Long, String> payments = entityMetadata("payment", ORDERS);

        assertThatThrownBy(() -> com.joxette.index.EntityRowsScrub.scrub(conn, "order",
                com.joxette.index.EntityRowsScrub.Selection.entityId("o-1"), Set.of()))
                .isInstanceOf(ConflictException.class).hasMessageContaining("payment");
        assertThat(entityMetadata("payment", ORDERS)).isEqualTo(payments);
        assertThat(com.joxette.index.EntityRowsScrub.typesToScrub(conn, "order",
                com.joxette.index.EntityRowsScrub.Selection.entityId("o-1"))).containsExactly("payment");
        assertThat(com.joxette.index.EntityRowsScrub.typesToScrub(conn, "order",
                com.joxette.index.EntityRowsScrub.Selection.entityId("o-9"))).isEmpty();
    }

    // ------------------------------------------------------------------ truncate leaves the entity rows behind

    /**
     * Spec 8.3: a topic truncate deletes every general row and keeps the entity rows; in the same transaction (on the
     * drain) it clears their metadata, every entity type of that topic and nothing of another topic. A repeat clears
     * nothing more.
     */
    @ParameterizedTest(name = "inlining row limit {0}")
    @ValueSource(ints = {0, 2000})
    void truncate_clearsTheMetadataOfTheTopicsEntityRows(int inliningRowLimit) throws Exception {
        open(inliningRowLimit);
        fixtureWithEntityMetadata();
        Map<Long, String> audit = entityMetadata("payment", AUDIT);

        assertThat(service.truncateTopicCassette(ORDERS)).isEqualTo(7);

        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1")).isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE topic = ? AND metadata IS NOT NULL", ORDERS))
                .isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment WHERE topic = ? AND metadata IS NOT NULL", ORDERS))
                .isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).as("entity rows stay").isEqualTo(7);
        assertThat(entityMetadata("payment", AUDIT)).isEqualTo(audit);
        assertThat(recording.sql()).as("the lake work is not on the shared connection")
                .allSatisfy(sql -> assertThat(sql).doesNotContain("lake.main"));

        assertThat(service.truncateTopicCassette(ORDERS)).isZero();
        assertThat(entityMetadata("payment", AUDIT)).isEqualTo(audit);
        for (String target : List.of(CompactionLockManager.targetForEntityType("order"),
                CompactionLockManager.targetForEntityType("payment"),
                CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow())) {
            assertThat(locks.tryAcquireExclusive(target)).as("%s released", target).isTrue();
            locks.releaseExclusive(target);
        }
    }

    @Test
    void truncate_isRefusedWhileCompactionHoldsAnEntityTableItWouldScrub() throws Exception {
        open(2000);
        fixtureWithEntityMetadata();
        Map<Long, String> payments = entityMetadata("payment", ORDERS);
        String target = CompactionLockManager.targetForEntityType("payment");
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            assertThatThrownBy(() -> service.truncateTopicCassette(ORDERS)).isInstanceOf(ConflictException.class)
                    .hasMessageContaining(target);
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1")).isEqualTo(7);
        assertThat(entityMetadata("payment", ORDERS)).isEqualTo(payments);
        String general = CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow();
        assertThat(locks.tryAcquireExclusive(general)).as("released").isTrue();
        locks.releaseExclusive(general);
    }

    /** Inside the transaction an entity table with rows to clear that the truncate holds no lock for is refused. */
    @Test
    void theGeneralDeleteScrubRefusesAnEntityTableItHoldsNoLockFor() throws Exception {
        open(2000);
        fixtureWithEntityMetadata();
        Map<Long, String> payments = entityMetadata("payment", ORDERS);
        assertThat(com.joxette.index.EntityRowsScrub.typesForGeneralDelete(conn, ORDERS, "general_shop_orders_v1",
                com.joxette.index.EntityRowsScrub.GeneralDelete.all())).containsExactly("order", "payment");
        assertThat(com.joxette.index.EntityRowsScrub.typesForGeneralDelete(conn, "shop.none", "general_shop_none",
                com.joxette.index.EntityRowsScrub.GeneralDelete.all())).isEmpty();

        assertThatThrownBy(() -> com.joxette.index.EntityRowsScrub.scrubForGeneralDelete(conn, ORDERS,
                "general_shop_orders_v1", com.joxette.index.EntityRowsScrub.GeneralDelete.all(), Set.of("order")))
                .isInstanceOf(ConflictException.class).hasMessageContaining("entity_payment");
        assertThat(entityMetadata("payment", ORDERS)).isEqualTo(payments);
    }

    @Test
    void aSecondDelete_scrubsNothing() throws Exception {
        open(2000);
        fixture();
        service.deleteEntityFromCassette("order", "o-1");
        Map<Long, String> once = generalMetadata();

        assertThat(service.deleteEntityFromCassette("order", "o-1")).isZero();
        assertThat(generalMetadata()).isEqualTo(once);
    }

    @Test
    void everyValueIsBound_andTheTableNameComesFromTheNormalizedTopic() throws Exception {
        open(2000);
        String evil = "x') OR 1=1 --";
        message(1, "{\"order\":\"" + evil + "\"}", "order", evil);
        message(2, "{\"order\":\"o-2\"}", "order", "o-2");
        SqlRecordingConnection direct = SqlRecordingConnection.wrap(conn);

        long scrubbed = CassetteLifecycleService.scrubGeneralMetadata(direct.connection(), "order", evil,
                Set.of("general_shop_orders_v1"));

        assertThat(scrubbed).isOne();
        assertThat(direct.sql()).isNotEmpty().allSatisfy(sql -> assertThat(sql).doesNotContain(evil)
                .doesNotContain(ORDERS));
        assertThat(direct.sql()).anySatisfy(sql -> assertThat(sql).startsWith(
                "UPDATE lake.main.general_shop_orders_v1 g SET metadata = NULL"));
        assertThat(generalMetadata()).containsEntry(1L, null).doesNotContainEntry(2L, null);
        assertThat(service.deleteEntityFromCassette("order", evil)).isOne();
    }

    /** The lake work runs on the write channel's drain connection; only known_entities uses the shared one. */
    @Test
    void theLakeWorkLeavesTheSharedConnection_onlyKnownEntitiesUsesIt() throws Exception {
        open(2000);
        fixture();

        service.deleteEntityFromCassette("order", "o-1");

        assertThat(recording.sql()).isNotEmpty().allSatisfy(sql -> assertThat(sql).doesNotContain("lake.main"));
        assertThat(recording.sql()).anySatisfy(sql -> assertThat(sql).startsWith("DELETE FROM known_entities"));
    }

    /** A general table the delete holds no compaction lock for is never scrubbed: the transaction is refused. */
    @Test
    void theScrubRefusesAGeneralTableItHoldsNoLockFor() throws Exception {
        open(2000);
        fixture();

        assertThatThrownBy(() -> CassetteLifecycleService.scrubGeneralMetadata(conn, "order", "o-1", Set.of()))
                .isInstanceOf(ConflictException.class).hasMessageContaining(ORDERS);
        assertThat(generalMetadata().get(1L)).contains("o-1");
    }

    /**
     * The drain VT is busy (a maintenance task that waits), so the erasure can't start within the timeout: it is
     * withdrawn, the request fails with 503, nothing changed, and every lock is released.
     */
    @Test
    void anErasureThatCannotStartInTime_isWithdrawn_with503_andChangesNothing() throws Exception {
        open(2000);
        fixture();
        CountDownLatch release = new CountDownLatch(1);
        DuckLakeWriteChannel.MaintenanceTask<Boolean> blocker =
                writeChannel.submitMaintenance("test: hold the drain", c -> {
                    try {
                        return release.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                });
        service.setEraseTimeout(Duration.ofMillis(300));
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1"))
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("did not start");
        } finally {
            release.countDown();
        }
        assertThat(blocker.result().get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(5);
        assertThat(generalMetadata().get(1L)).contains("o-1");
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        assertThat(locks.tryAcquireExclusive(entityTarget)).as("locks released").isTrue();
        locks.releaseExclusive(entityTarget);

        service.setEraseTimeout(Duration.ofSeconds(30));
        assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
    }

    @Test
    void aFailingScrub_rollsTheEntityDeleteBack() throws Exception {
        open(2000);
        fixture();
        // a general table the scrub cannot update (no metadata column): the UPDATE fails inside the transaction
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE lake.main.general_shop_broken (kafka_partition INTEGER, kafka_offset BIGINT,"
                    + " kafka_timestamp TIMESTAMPTZ)");
        }
        entityRow("order", "o-1", "shop.broken", 8, T0);

        assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1")).isInstanceOf(SQLException.class);

        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(6);
        assertThat(count("SELECT count(*) FROM known_entities WHERE entity_id = ?", "o-1")).isOne();
        assertThat(generalMetadata().get(1L)).contains("o-1");
        // the shared connection is left usable
        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isEqualTo(8);
    }

    @Test
    void isRefusedWhileCompactionHoldsAGeneralTableItWouldScrub() throws Exception {
        open(2000);
        fixture();
        String target = CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow();
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1")).isInstanceOf(ConflictException.class);
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(5);
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        assertThat(locks.tryAcquireExclusive(entityTarget)).as("the entity type's lock was released").isTrue();
        locks.releaseExclusive(entityTarget);
        assertThat(service.deleteEntityFromCassette("order", "o-1")).as("and the delete goes through afterwards")
                .isEqualTo(6);
    }

    /**
     * The drain is busy and the maintenance queue full: queueing fails fast (no long block), the erasure answers 503
     * at once without changing anything and leaves no compaction lock behind.
     */
    @Test
    void aFullMaintenanceQueue_failsFast_andTheErasureAnswers503WithoutHoldingLocks() throws Exception {
        open(2000);
        fixture();
        CountDownLatch release = new CountDownLatch(1);
        List<DuckLakeWriteChannel.MaintenanceTask<Boolean>> queued = new ArrayList<>();
        try {
            CountDownLatch started = new CountDownLatch(1);
            writeChannel.submitMaintenance("test: hold the drain", c -> {
                started.countDown();
                return awaitQuietly(release);
            });
            assertThat(started.await(10, TimeUnit.SECONDS)).as("the drain picked it up").isTrue();
            while (true) {   // fill every free slot
                try {
                    queued.add(writeChannel.submitMaintenance("test: filler", c -> true));
                } catch (RejectedExecutionException full) {
                    break;
                }
            }
            assertThat(queued).isNotEmpty();
            long start = System.nanoTime();
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1"))
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("queue is full");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
            for (String target : List.of(CompactionLockManager.targetForEntityType("order"),
                    CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow())) {
                assertThat(locks.tryAcquireExclusive(target)).as("%s released", target).isTrue();
                locks.releaseExclusive(target);
            }
        } finally {
            release.countDown();
        }
        for (DuckLakeWriteChannel.MaintenanceTask<Boolean> task : queued) assertThat(task.result().get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(5);
        assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
    }

    static boolean awaitQuietly(CountDownLatch latch) {
        try {
            return latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * A recorder appending a batch to the same general and entity tables every 250 ms (its own duplicate() connection,
     * retrying transient failures as {@code DuckLakeWriteChannel} does) while the delete runs: no written row is lost,
     * the writer never sees a non-transient failure, and the delete commits, retrying its own commit conflicts.
     */
    @ParameterizedTest(name = "inlining row limit {0}")
    @ValueSource(ints = {0, 2000})
    void aConcurrentRecorderWrite_losesNoRows_andTheDeleteStillCommits(int inliningRowLimit) throws Exception {
        open(inliningRowLimit);
        fixture();
        try (Writer writer = new Writer(((DuckDBConnection) conn).duplicate(), 250)) {
            await().atMost(Duration.ofSeconds(10)).until(() -> writer.batches.get() >= 2);
            assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
            long afterDelete = writer.batches.get();
            await().atMost(Duration.ofSeconds(10)).until(() -> writer.batches.get() >= afterDelete + 2);
            writer.close();
            assertWriterLostNothing(writer);
        }
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1 WHERE metadata IS NOT NULL"
                + " AND CAST(metadata.entities.order AS VARCHAR) = 'o-1'")).isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isZero();
    }

    /**
     * A writer committing back to back can keep every commit of the delete's transaction conflicting. The delete then
     * gives up with a 409 and changes nothing (the id stays in both tables, to be erased by a retry), or it commits both
     * the scrub and the delete; either way the writer loses nothing.
     */
    @Test
    void underBackToBackWrites_theDeleteIsAllOrNothing() throws Exception {
        open(2000);
        fixture();
        Map<Long, String> before = generalMetadata();
        try (Writer writer = new Writer(((DuckDBConnection) conn).duplicate(), 0)) {
            await().atMost(Duration.ofSeconds(10)).until(() -> writer.batches.get() >= 2);
            boolean committed;
            try {
                service.deleteEntityFromCassette("order", "o-1");
                committed = true;
            } catch (ConflictException e) {
                committed = false;
            }
            writer.close();
            assertWriterLostNothing(writer);
            long o1Rows = count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'");
            if (committed) {
                assertThat(o1Rows).isZero();
                assertThat(generalMetadata()).containsEntry(1L, null).containsEntry(3L, null);
            } else {
                assertThat(o1Rows).isEqualTo(5);
                assertThat(generalMetadata()).containsAllEntriesOf(before);
            }
        }
    }

    void assertWriterLostNothing(Writer writer) throws SQLException {
        assertThat(writer.failure.get()).isNull();
        long written = writer.batches.get() * 10;
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1 WHERE kafka_offset >= 100"))
                .isEqualTo(written);
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-2' AND kafka_offset >= 100"))
                .isEqualTo(written);
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1 WHERE kafka_offset >= 100"
                + " AND CAST(metadata.entities.order AS VARCHAR) = 'o-2'")).as("the writer's metadata is untouched")
                .isEqualTo(written);
    }

    /** Writes a batch every {@code delayMs} (0: back to back) on a scheduler thread until closed. */
    static final class Writer implements AutoCloseable {
        final AtomicLong batches = new AtomicLong();
        final AtomicLong retries = new AtomicLong();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Connection connection;
        private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        private long offset = 100;

        Writer(Connection connection, long delayMs) {
            this.connection = connection;
            scheduler.scheduleWithFixedDelay(this::writeOne, 0, Math.max(delayMs, 1), TimeUnit.MILLISECONDS);
        }

        private void writeOne() {
            if (failure.get() != null) return;
            try {
                writeBatch(connection, offset);
                batches.incrementAndGet();
                offset += 10;
            } catch (SQLException e) {
                if (DuckDbErrors.isTransient(e)) retries.incrementAndGet();   // the same batch again next tick
                else failure.set(e);
            }
        }

        @Override
        public void close() throws Exception {
            if (scheduler.isShutdown()) return;
            scheduler.shutdown();
            assertThat(scheduler.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
            connection.close();
        }
    }

    /**
     * Cost guard, run with {@code -Djoxette.perf=true}: 1M general rows over 60 days flushed to Parquet, 50,000 orders
     * of 20 messages each spread over the 60 days; erases one order. Unindexed rows are the baseline.
     */
    @ParameterizedTest(name = "indexed {0}")
    @ValueSource(booleans = {false, true})
    @EnabledIfSystemProperty(named = "joxette.perf", matches = "true")
    void cost_eraseOneOrderFromOneMillionRows(boolean indexed) throws Exception {
        open(2000);
        int rows = 1_000_000;
        long stepMicros = Duration.ofDays(60).toNanos() / 1000 / rows;
        String at = "TIMESTAMPTZ '" + T0.plus(Duration.ofDays(60)) + "' - to_microseconds(CAST(i AS BIGINT) * " + stepMicros + ")";
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO lake.main.general_shop_orders_v1 (recorded_at, kafka_offset, kafka_partition,"
                    + " kafka_timestamp, kafka_value, metadata, headers) SELECT " + at + ", i, 0, " + at
                    + ", repeat('x', 200)::BLOB, " + (indexed ? "from_json('{\"entities\":{\"order\":\"o-' || (i % 50000)"
                    + " || '\"},\"stamp\":\"s1\"}', '" + SCHEMA + "')::VARIANT" : "NULL") + ", [] FROM range(" + rows + ") r(i)");
            st.execute("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, kafka_value, headers) SELECT " + at + ", 'o-' || (i % 50000),"
                    + " (i % 50000) % 16, '" + ORDERS + "', i, 0, " + at + ", repeat('x', 200)::BLOB, [] FROM range("
                    + rows + ") r(i)");
        }
        DuckDBTestSupport.flushInlinedData(conn);
        String files = "SELECT count(*) FROM ducklake_list_files('lake', 'general_shop_orders_v1')";
        long filesBefore = count(files);

        long start = System.nanoTime();
        long deleted = service.deleteEntityFromCassette("order", "o-7");
        long ms = (System.nanoTime() - start) / 1_000_000;

        System.out.printf("GDPR scrub cost (indexed %s): %d rows, %d entity rows deleted, %d ms, general files %d -> %d%n",
                indexed, rows, deleted, ms, filesBefore, count(files));
        assertThat(deleted).isEqualTo(20);
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1 WHERE metadata IS NOT NULL"
                + " AND CAST(metadata.entities.order AS VARCHAR) = 'o-7'")).isZero();
    }

    /** Ten messages routed to o-2, general and entity rows in one transaction, so a failed attempt leaves nothing. */
    static void writeBatch(Connection writer, long offset) throws SQLException {
        try (Statement st = writer.createStatement()) {
            st.execute("BEGIN TRANSACTION");
            st.execute("INSERT INTO lake.main.general_shop_orders_v1 (recorded_at, kafka_offset, kafka_partition,"
                    + " kafka_timestamp, metadata, headers) SELECT now(), i, 0, now(), from_json('{\"entities\":"
                    + "{\"order\":\"o-2\"},\"stamp\":\"s1\"}', '" + SCHEMA + "')::VARIANT, [] FROM range(" + offset + ", "
                    + (offset + 10) + ") r(i)");
            st.execute("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, headers) SELECT now(), 'o-2', 0, '" + ORDERS + "', i, 0, now(), []"
                    + " FROM range(" + offset + ", " + (offset + 10) + ") r(i)");
            st.execute("COMMIT");
        } catch (SQLException e) {
            DuckDbSession.rollbackQuietly(writer, "test writer");
            throw e;
        }
    }
}
