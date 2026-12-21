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
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 16), ('payment', 16)");
        }
        stamp(ORDERS);   // the index has written to the topic (a stamp is registered before rows carry it)
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        recording = SqlRecordingConnection.wrap(conn);
        locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        meters = new SimpleMeterRegistry();
        writeChannel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), new JoxetteMetrics(meters));
        writeChannel.start();
        service = new CassetteLifecycleService(recording.connection(), props, new ConfigRepository(conn, props),
                Optional.empty(), null, new ObjectMapper(), locks, writeChannel,
                new com.joxette.index.EntityIndexScrubService(conn, locks));
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (writeChannel != null) writeChannel.stop();
        if (conn != null) conn.close();
    }

    /** A written {@code metadata_index_stamps} row for {@code topic}: the index has written (or is about to write) there. */
    void stamp(String topic) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO metadata_index_stamps (stamp, topic, config,"
                + " first_used_at, written_from) VALUES (?, ?, '{}', now(), now())")) {
            ps.setString(1, "s-" + topic);
            ps.setString(2, topic);
            ps.executeUpdate();
        }
    }

    void unstamp(String topic) throws SQLException {
        unstamp(topic, false);
    }

    /** No stamp, or ({@code registeredOnly}) a stamp a reload registered with the index off: never written. */
    void unstamp(String topic, boolean registeredOnly) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(registeredOnly
                ? "UPDATE metadata_index_stamps SET written_from = NULL WHERE topic = ?"
                : "DELETE FROM metadata_index_stamps WHERE topic = ?")) {
            ps.setString(1, topic);
            ps.executeUpdate();
        }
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

    /** Caches of the type's rows (the SOL preview's pages) are told once the erasure ends, scrubbed or not. */
    @ParameterizedTest(name = "topic stamped: {0}")
    @ValueSource(booleans = {true, false})
    void gdprDelete_publishesEntityRowsRemovedForItsType(boolean stamped) throws Exception {
        open(2000);
        fixture();
        if (!stamped) unstamp(ORDERS);
        List<Object> events = new java.util.ArrayList<>();
        service.setApplicationEventPublisher(events::add);

        service.deleteEntityFromCassette("order", "o-1");

        assertThat(events).containsExactly(new com.joxette.erasure.EntityRowsRemoved("order"));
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

    // ------------------------------------------------------------------ entity truncate and entity-type delete

    /**
     * Spec 8.3: an entity truncate deletes every row of the type; in the same transaction, on its own connection, the
     * general rows naming the type lose their metadata. Rows naming only other types are untouched, and a general row
     * recorded after the newest entity row (a message the truncate's snapshot didn't see) keeps its index.
     */
    @ParameterizedTest(name = "inlining row limit {0}")
    @ValueSource(ints = {0, 2000})
    void entityTruncate_clearsTheGeneralRowsNamingTheType(int inliningRowLimit) throws Exception {
        open(inliningRowLimit);
        fixture();
        message(8, "{\"payment\":\"p-9\"}", "payment", "p-9");
        insertGeneral(10, T0.plus(Duration.ofHours(84)), T0.plus(Duration.ofDays(20)), "{\"order\":\"o-7\"}");
        Map<Long, String> before = generalMetadata();

        assertThat(service.truncateEntityCassette("order")).isEqualTo(7);

        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment")).isEqualTo(3);
        Map<Long, String> after = generalMetadata();
        for (long offset : new long[]{1, 2, 3, 4, 5, 6}) assertThat(after.get(offset)).as("offset %d", offset).isNull();
        assertThat(after).containsEntry(8L, before.get(8L)).containsEntry(10L, before.get(10L));
        assertThat(recording.sql()).as("not on the shared connection").allSatisfy(sql -> assertThat(sql)
                .doesNotContain("lake.main"));

        assertThat(service.truncateEntityCassette("order")).isZero();
        assertThat(generalMetadata()).isEqualTo(after);
        for (String target : List.of(CompactionLockManager.targetForEntityType("order"),
                CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow())) {
            assertThat(locks.tryAcquireExclusive(target)).as("%s released", target).isTrue();
            locks.releaseExclusive(target);
        }
    }

    @Test
    void entityTruncate_isRefusedWhileCompactionHoldsAGeneralTableItWouldScrub() throws Exception {
        open(2000);
        fixture();
        Map<Long, String> before = generalMetadata();
        String target = CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow();
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            assertThatThrownBy(() -> service.truncateEntityCassette("order")).isInstanceOf(ConflictException.class)
                    .hasMessageContaining(target);
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isEqualTo(7);
        assertThat(generalMetadata()).isEqualTo(before);
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        assertThat(locks.tryAcquireExclusive(entityTarget)).as("released").isTrue();
        locks.releaseExclusive(entityTarget);
    }

    /**
     * Entity-type delete: every general row naming the type, with no time bound, in the topics of its entity rows and
     * of its mappings, loses its metadata before the DROP, which runs while the locks are held.
     */
    @Test
    void entityTypeDelete_clearsEveryGeneralRowNamingTheType_thenDrops() throws Exception {
        open(2000);
        fixture();
        message(8, "{\"payment\":\"p-9\"}", "payment", "p-9");
        try (Statement st = conn.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_order WHERE topic = '" + ORDERS + "'");   // only the mapping names it
        }
        Map<Long, String> before = generalMetadata();
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        com.joxette.index.EntityIndexScrubService scrub = new com.joxette.index.EntityIndexScrubService(conn, locks);

        scrub.scrubThenDrop("order", List.of(ORDERS), () -> {
            assertThat(locks.tryAcquireExclusive(entityTarget)).as("held through the drop").isFalse();
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE lake.main.entity_order");
            }
        });

        Map<Long, String> after = generalMetadata();
        for (long offset : new long[]{1, 2, 3, 4, 6}) assertThat(after.get(offset)).as("offset %d", offset).isNull();
        assertThat(after).containsEntry(8L, before.get(8L));
        assertThat(count("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'entity_order'")).isZero();
        assertThat(locks.tryAcquireExclusive(entityTarget)).isTrue();
        locks.releaseExclusive(entityTarget);
    }

    // ------------------------------------------------------------------ ix_stamp goes with metadata

    /** Gives every general row that has metadata the flat copy of its stamp, as the writer does. */
    void markIxStamps() throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("UPDATE lake.main.general_shop_orders_v1 SET ix_stamp = 's1' WHERE metadata IS NOT NULL");
        }
    }

    /** offset → ix_stamp (null when NULL), every general row. */
    Map<Long, String> generalIxStamps() throws SQLException {
        Map<Long, String> out = new LinkedHashMap<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_offset, ix_stamp FROM lake.main.general_shop_orders_v1"
                     + " ORDER BY kafka_offset, recorded_at")) {
            while (rs.next()) out.put(rs.getLong(1), rs.getString(2));
        }
        return out;
    }

    /** No row may be read as indexed (stamp set) with its members gone. */
    void assertNoStampWithoutMetadata() throws SQLException {
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders_v1"
                + " WHERE ix_stamp IS NOT NULL AND metadata IS NULL")).isZero();
    }

    @Test
    void scrubClearsIxStamp_gdprDelete() throws Exception {
        open(2000);
        fixture();
        markIxStamps();

        service.deleteEntityFromCassette("order", "o-1");

        Map<Long, String> stamps = generalIxStamps();
        assertThat(stamps.get(1L)).isNull();
        assertThat(stamps.get(3L)).isNull();
        assertThat(stamps.get(6L)).isNull();
        assertThat(stamps.get(2L)).isEqualTo("s1");
        assertThat(stamps.get(4L)).isEqualTo("s1");
        assertNoStampWithoutMetadata();
    }

    @Test
    void scrubClearsIxStamp_entityTruncate() throws Exception {
        open(2000);
        fixture();
        message(8, "{\"payment\":\"p-9\"}", "payment", "p-9");
        markIxStamps();

        service.truncateEntityCassette("order");

        Map<Long, String> stamps = generalIxStamps();
        for (long offset : new long[]{1, 2, 3, 4, 6}) assertThat(stamps.get(offset)).as("offset %d", offset).isNull();
        assertThat(stamps.get(8L)).isEqualTo("s1");
        assertNoStampWithoutMetadata();
    }

    @Test
    void scrubClearsIxStamp_entityTypeDelete() throws Exception {
        open(2000);
        fixture();
        message(8, "{\"payment\":\"p-9\"}", "payment", "p-9");
        markIxStamps();
        com.joxette.index.EntityIndexScrubService scrub = new com.joxette.index.EntityIndexScrubService(conn, locks);

        scrub.scrubThenDrop("order", List.of(ORDERS), () -> {
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE lake.main.entity_order");
            }
        });

        Map<Long, String> stamps = generalIxStamps();
        for (long offset : new long[]{1, 2, 3, 4, 6}) assertThat(stamps.get(offset)).as("offset %d", offset).isNull();
        assertThat(stamps.get(8L)).isEqualTo("s1");
        assertNoStampWithoutMetadata();
    }

    /** A general table whose migration failed has no ix_stamp: the scrubs must still run (and NULL the metadata). */
    @Test
    void scrubsOnAGeneralTableWithoutIxStamp_stillClearMetadata() throws Exception {
        open(2000);
        fixture();
        try (Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE lake.main.general_shop_orders_v1 DROP COLUMN ix_stamp");
        }

        service.deleteEntityFromCassette("order", "o-1");
        assertThat(generalMetadata()).containsEntry(1L, null).containsEntry(3L, null);
        assertThat(generalMetadata().get(2L)).contains("o-2");

        service.truncateEntityCassette("order");
        assertThat(generalMetadata()).containsEntry(2L, null).containsEntry(4L, null);
    }

    void insertGeneral(long offset, Instant ts, Instant recordedAt, String entitiesJson) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_shop_orders_v1"
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers)"
                + " VALUES (?, ?, 0, ?, NULL, NULL, from_json(?, '" + SCHEMA + "')::VARIANT, [])")) {
            ps.setTimestamp(1, Timestamp.from(recordedAt));
            ps.setLong(2, offset);
            ps.setTimestamp(3, Timestamp.from(ts));
            ps.setString(4, "{\"entities\":" + entitiesJson + ",\"stamp\":\"s1\"}");
            ps.executeUpdate();
        }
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

    /**
     * No topic of the entity's rows has a written stamp: none at all, or only one a router reload registered while the
     * index was off (the default config). Nothing can name the id, so the erasure scrubs nothing, takes no general
     * table's lock, and deletes on its own connection rather than the drain (a busy drain and a merge holding the
     * general table don't hold it up).
     */
    @ParameterizedTest(name = "stamp registered with the index off: {0}")
    @ValueSource(booleans = {false, true})
    void withoutAWrittenStamp_theErasureDeletesOffTheDrain_scrubsNothing_andLocksNoGeneralTable(boolean registeredOnly)
            throws Exception {
        open(2000);
        fixture();
        unstamp(ORDERS, registeredOnly);
        Map<Long, String> before = generalMetadata();
        String general = CompactionLockManager.targetForLakeTable("general_shop_orders_v1").orElseThrow();
        CountDownLatch release = new CountDownLatch(1);
        assertThat(locks.tryAcquireExclusive(general)).as("a merge holds the general table").isTrue();
        try {
            writeChannel.submitMaintenance("test: hold the drain", c -> awaitQuietly(release));
            service.setEraseTimeout(Duration.ofMillis(300));

            assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
        } finally {
            release.countDown();
            locks.releaseExclusive(general);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-2'")).isEqualTo(2);
        assertThat(generalMetadata()).as("nothing scrubbed").isEqualTo(before);
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        assertThat(locks.tryAcquireExclusive(entityTarget)).as("released").isTrue();
        locks.releaseExclusive(entityTarget);
    }

    /**
     * GDPR erasure must not rely on the bucket invariant: rows written under an earlier bucket count (here 4, today 16)
     * are erased too, with or without a stamp (scrub on the drain, or the off-drain delete), and their general rows'
     * index is cleared when the topic is stamped.
     */
    @ParameterizedTest(name = "stamped {0}")
    @ValueSource(booleans = {true, false})
    void rowsWrittenUnderAnEarlierBucketCount_areErasedAndScrubbed(boolean stamped) throws Exception {
        open(2000);
        fixture();
        if (!stamped) unstamp(ORDERS);
        int oldBucket = MessageRouter.computeBucket("order", "o-1", 4);
        assertThat(oldBucket).as("a bucket today's count doesn't give").isNotEqualTo(MessageRouter.computeBucket("order",
                "o-1", 16));
        Instant ts = T0.plus(Duration.ofDays(9));
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_shop_orders_v1"
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers)"
                + " VALUES (?, 9, 0, ?, NULL, NULL, from_json(?, '" + SCHEMA + "')::VARIANT, [])")) {
            ps.setTimestamp(1, Timestamp.from(ts));
            ps.setTimestamp(2, Timestamp.from(ts));
            ps.setString(3, "{\"entities\":{\"order\":\"o-1\"},\"stamp\":\"s1\"}");
            ps.executeUpdate();
        }
        DuckDBTestSupport.insertEntityRow(conn, "order", "o-1", oldBucket, null, ORDERS, 0, 9, ts, ts, null, null);

        assertThat(service.deleteEntityFromCassette("order", "o-1")).as("6 entity rows + 1 known_entities row")
                .isEqualTo(7);

        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isZero();
        if (stamped) assertThat(generalMetadata()).containsEntry(9L, null);
        else assertThat(generalMetadata().get(9L)).as("unstamped: never scrubbed").contains("o-1");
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
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("did not start")
                    .satisfies(e -> assertRetryable(e, "maintenance-busy"));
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

    /**
     * The request thread is interrupted while a piece of its lake work runs on the drain: the request fails with 503
     * ("still running") and the compaction locks stay held until that work ends, then are released.
     */
    @Test
    void anInterruptedWaitForRunningErasureWork_keepsTheLocksUntilItEnds() throws Exception {
        open(2000);
        fixture();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        service.setDrainWorkHook(() -> {
            started.countDown();
            awaitQuietly(release);
        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread request = Thread.ofPlatform().start(() -> {
            try {
                service.deleteEntityFromCassette("order", "o-1");
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        try {
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            request.interrupt();
            request.join(Duration.ofSeconds(10));
            assertThat(request.isAlive()).isFalse();
            assertThat(failure.get()).isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("still running")
                    .satisfies(e -> assertRetryable(e, "erasure-running"));
            assertThat(locks.tryAcquireExclusive(entityTarget)).as("held while the work runs").isFalse();
        } finally {
            service.setDrainWorkHook(null);
            release.countDown();
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> locks.tryAcquireExclusive(entityTarget));
        locks.releaseExclusive(entityTarget);
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).as("the work completed")
                .isZero();
        assertThat(service.deleteEntityFromCassette("order", "o-1")).as("the repeat confirms it, deleting known_entities")
                .isOne();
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
        stamp("shop.broken");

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
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1")).isInstanceOf(ConflictException.class)
                    .satisfies(e -> assertRetryable(e, "table-locked"));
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
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("queue is full")
                    .satisfies(e -> assertRetryable(e, "maintenance-busy"));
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

    /**
     * Review M6: the request thread is interrupted while it waits to queue its drain work (the queue is full). The
     * work is withdrawn, so it answers like an interrupted wait for work that never started: 503 maintenance-busy.
     */
    @Test
    void anInterruptWhileQueueing_isMaintenanceBusy_likeAnInterruptedWait() throws Exception {
        open(2000);
        fixture();
        CountDownLatch release = new CountDownLatch(1);
        List<DuckLakeWriteChannel.MaintenanceTask<Boolean>> queued = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            CountDownLatch started = new CountDownLatch(1);
            writeChannel.submitMaintenance("test: hold the drain", c -> {
                started.countDown();
                return awaitQuietly(release);
            });
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            while (true) {
                try {
                    queued.add(writeChannel.submitMaintenance("test: filler", c -> true));
                } catch (RejectedExecutionException full) {
                    break;
                }
            }
            Thread request = Thread.ofPlatform().start(() -> {
                Thread.currentThread().interrupt();   // already interrupted when the enqueue starts waiting
                try {
                    service.deleteEntityFromCassette("order", "o-1");
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            request.join(Duration.ofSeconds(10));
            assertThat(request.isAlive()).isFalse();
        } finally {
            release.countDown();
        }
        assertThat(failure.get()).isInstanceOf(UpstreamUnavailableException.class)
                .satisfies(e -> assertRetryable(e, "maintenance-busy"));
        for (DuckLakeWriteChannel.MaintenanceTask<Boolean> task : queued) assertThat(task.result().get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(5);
    }

    /** A busy answer the UI repeats: the given {@code reason} and {@code Retry-After: 5}. */
    private static void assertRetryable(Throwable e, String reason) {
        assertThat(e).isInstanceOf(com.joxette.api.error.JoxetteException.class);
        com.joxette.api.error.JoxetteException je = (com.joxette.api.error.JoxetteException) e;
        assertThat(je.reason()).isEqualTo(reason);
        assertThat(je.retryAfter()).isEqualTo(Duration.ofSeconds(5));
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void sneakyThrow(Throwable t) throws E {
        throw (E) t;
    }

    @Test
    void aMergeHoldingTheEntityTypesLock_isTableLocked() throws Exception {
        open(2000);
        fixture();
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        assertThat(locks.tryAcquireExclusive(entityTarget)).isTrue();
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1")).isInstanceOf(ConflictException.class)
                    .satisfies(e -> assertRetryable(e, "table-locked"));
        } finally {
            locks.releaseExclusive(entityTarget);
        }
        assertThat(service.deleteEntityFromCassette("order", "o-1")).isEqualTo(6);
    }

    /** Review I2/M2: with no time left when the drain step comes, nothing is queued: 503 maintenance-busy, no change. */
    @Test
    void noDrainWorkIsQueuedOnceTheDeadlineHasPassed() throws Exception {
        open(2000);
        fixture();
        java.util.concurrent.atomic.AtomicInteger ran = new java.util.concurrent.atomic.AtomicInteger();
        service.setDrainWorkHook(ran::incrementAndGet);
        service.setEraseTimeout(Duration.ZERO);
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .satisfies(e -> assertRetryable(e, "maintenance-busy"));
            // a task queued anyway would run on the idle drain within moments
            assertThat(writeChannel.submitMaintenance("test: barrier", c -> true).result().get(10, TimeUnit.SECONDS))
                    .isTrue();
            assertThat(ran).as("no erasure work reached the drain").hasValue(0);
        } finally {
            service.setDrainWorkHook(null);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isEqualTo(5);
    }

    /** The erasure's drain work outlives the request deadline: 503 erasure-running, and the work still completes. */
    @Test
    void aRunningErasurePastTheDeadline_isErasureRunning() throws Exception {
        open(2000);
        fixture();
        CountDownLatch release = new CountDownLatch(1);
        service.setDrainWorkHook(() -> awaitQuietly(release));
        service.setEraseTimeout(Duration.ofMillis(300));
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .satisfies(e -> assertRetryable(e, "erasure-running"));
        } finally {
            service.setDrainWorkHook(null);
            release.countDown();
        }
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isZero());
    }

    /**
     * Review focus 1: the UI repeats the request while the first attempt's drain work still runs. The repeat finds
     * the entity type's lock held by that work: 409 table-locked (retryable), and a later repeat succeeds.
     */
    @Test
    void aRetryWhileThePreviousErasureStillRuns_isTableLocked() throws Exception {
        open(2000);
        fixture();
        CountDownLatch release = new CountDownLatch(1);
        service.setDrainWorkHook(() -> awaitQuietly(release));
        service.setEraseTimeout(Duration.ofMillis(300));
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1"))
                    .satisfies(e -> assertRetryable(e, "erasure-running"));
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1")).isInstanceOf(ConflictException.class)
                    .satisfies(e -> assertRetryable(e, "table-locked"));
        } finally {
            service.setDrainWorkHook(null);
            release.countDown();
        }
        service.setEraseTimeout(Duration.ofSeconds(30));
        String entityTarget = CompactionLockManager.targetForEntityType("order");
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            if (!locks.tryAcquireExclusive(entityTarget)) return false;
            locks.releaseExclusive(entityTarget);
            return true;
        });
        assertThat(service.deleteEntityFromCassette("order", "o-1")).as("the repeat confirms it").isOne();
    }

    /**
     * Review focus 2: the drain pieces of one request share its deadline. The first lake attempt takes ~200 ms and loses
     * a commit conflict; the retry (after 100 ms) only gets what is left of the 400 ms budget, so the request ends
     * within it. With a per-piece wait the retry would get a fresh 400 ms and finish.
     */
    @Test
    void drainPiecesShareOneRequestDeadline() throws Exception {
        open(2000);
        fixture();
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        CountDownLatch never = new CountDownLatch(1);
        service.setDrainWorkHook(() -> {
            try {
                never.await(calls.getAndIncrement() == 0 ? 200 : 600, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (calls.get() == 1) sneakyThrow(new SQLException("TransactionContext Error: Transaction conflict (test)"));
        });
        service.setEraseTimeout(Duration.ofMillis(400));
        long start = System.nanoTime();
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette("order", "o-1"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .satisfies(e -> assertRetryable(e, "erasure-running"));
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(650));
            assertThat(calls.get()).as("the retry ran").isEqualTo(2);
        } finally {
            service.setDrainWorkHook(null);
        }
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id = 'o-1'")).isZero());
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
     * of 20 messages each spread over the 60 days; erases one order. Unindexed rows are the baseline. With
     * {@code -Djoxette.test.s3-endpoint} the files go to object storage ({@link DuckDBTestSupport#newDuckLakeConnection}).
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
        long flushStart = System.nanoTime();
        DuckDBTestSupport.flushInlinedData(conn);
        System.out.printf("GDPR scrub cost setup: flush to Parquet %d ms%n", (System.nanoTime() - flushStart) / 1_000_000);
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
