package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.IndexRead;
import com.joxette.timeline.ResolvedSource;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamFind;
import com.joxette.timeline.StreamQuery;
import com.joxette.timeline.StreamSql;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Spec 8.3: an entity truncate decides what to scrub on the snapshot of the transaction that deletes the entity rows.
 * A batch committed after the up-front locks were taken (and a topic newly routed to the type) is deleted and scrubbed
 * together, so the index and today's probes agree afterwards (only/hide/(none)/find parity on the type).
 */
class EntityIndexScrubServiceTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-07T11:00:00Z");
    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String S1 = "00000000000000e1";
    static final IndexRead READ = new IndexRead(List.of(S1), Map.of(), List.of("order"), false, false);
    static final List<StreamSql.EntityTypeBuckets> ROUTED = List.of(new StreamSql.EntityTypeBuckets("order", 256));

    Connection conn;
    CompactionLockManager locks;
    EntityIndexScrubService service;
    final StreamSql sql = new StreamSql();
    final ResolvedSource src = ResolvedSource.ofTopics(List.of("shop.orders", "shop.refunds"), Map.of())
            .withFilterBuckets(Map.of("order", 256));

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        for (String topic : List.of("shop.orders", "shop.refunds")) {
            DuckDBTestSupport.createGeneralCassetteTable(conn, topic);
            DuckDBTestSupport.variantMetadata(conn, "lake.main.general_" + topic.replace('.', '_'));
        }
        DuckDBTestSupport.createEntityTable(conn, "order");
        for (String topic : List.of("shop.orders", "shop.refunds")) stamp(topic);
        locks = new CompactionLockManager(conn, new JoxetteProperties(), DuckDBTestSupport.newInstanceRegistry(conn));
        service = new EntityIndexScrubService(conn, locks);
        message(conn, "shop.orders", 1, "o-1", 1);
        message(conn, "shop.orders", 2, "o-2", 2);
        message(conn, "shop.orders", 3, null, 3);     // indexed, routed nowhere
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    /** A {@code metadata_index_stamps} row for {@code topic}: the index has written (or is about to write) there. */
    void stamp(String topic) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO metadata_index_stamps (stamp, topic, config,"
                + " first_used_at, written_from) VALUES (?, ?, '{}', now(), now())")) {
            ps.setString(1, "s-" + topic);
            ps.setString(2, topic);
            ps.executeUpdate();
        }
    }

    /**
     * A topic with no stamp was never written by the index, so no general row of it can name the type: truncate and
     * type delete (also the repeat that covers every general table) neither lock nor scan its table. Here the rows do
     * carry metadata (written by hand) to show they are left alone, and a merge holding the table doesn't cause a 409.
     */
    @ParameterizedTest(name = "{0}, stamp registered with the index off: {1}")
    @CsvSource({"truncate, false", "type delete, false", "repeated type delete, false",
            "truncate, true", "type delete, true", "repeated type delete, true"})
    void aTopicWithoutAWrittenStamp_isNeitherLockedNorScrubbed(String operation, boolean registeredOnly) throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute(registeredOnly ? "UPDATE metadata_index_stamps SET written_from = NULL"
                    : "DELETE FROM metadata_index_stamps");
        }
        String orders = CompactionLockManager.targetForLakeTable("general_shop_orders").orElseThrow();
        assertThat(locks.tryAcquireExclusive(orders)).as("a merge holds the general table").isTrue();
        try {
            switch (operation) {
                case "truncate" -> assertThat(service.truncateEntityCassette("order", List.of("shop.orders"))).isEqualTo(2);
                case "type delete" -> service.scrubThenDrop("order", List.of("shop.orders"), false, this::dropOrder);
                default -> service.scrubThenDrop("order", List.of(), true, this::dropOrder);
            }
        } finally {
            locks.releaseExclusive(orders);
        }
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders WHERE metadata.entities.order IS NOT NULL"))
                .as("left alone").isEqualTo(2);
    }

    /** Caches of the type's rows (the SOL preview's pages) are told once the truncate or type delete ends. */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {"truncate", "type delete"})
    void anEndedTruncateOrTypeDelete_publishesEntityRowsRemoved(String operation) throws Exception {
        List<Object> events = new java.util.ArrayList<>();
        service.setApplicationEventPublisher(events::add);

        if (operation.equals("truncate")) service.truncateEntityCassette("order", List.of("shop.orders"));
        else service.scrubThenDrop("order", List.of("shop.orders"), false, this::dropOrder);

        assertThat(events).containsExactly(new com.joxette.erasure.EntityRowsRemoved("order"));
    }

    /** A general row (indexed under S1, naming {@code orderId} when given) and its entity row. */
    static void message(Connection c, String topic, long offset, String orderId, int second) throws SQLException {
        String md = "{\"entities\":{" + (orderId == null ? "" : "\"order\":\"" + orderId + "\"") + "},\"stamp\":\"" + S1 + "\"}";
        Instant ts = T0.plusSeconds(second);
        DuckDBTestSupport.insertIndexedRow(c, topic, 0, offset, ts, "k" + offset, "{}", null, null, md, SCHEMA);
        if (orderId != null) {
            DuckDBTestSupport.insertEntityRow(c, "order", orderId, MessageRouter.computeBucket("order", orderId, 256), null,
                    topic, 0, offset, ts, ts.plusMillis(9), "k" + offset, "{}".getBytes());
        }
    }

    List<Map<String, Object>> run(SqlQuery q) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                List<Map<String, Object>> out = new ArrayList<>();
                while (rs.next()) {
                    Map<String, Object> r = new LinkedHashMap<>();
                    for (int i = 1; i <= md.getColumnCount(); i++) {
                        Object v = rs.getObject(i);
                        r.put(md.getColumnLabel(i), v instanceof byte[] b ? new String(b) : v);
                    }
                    out.add(r);
                }
                return out;
            }
        }
    }

    long count(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    void assertParity() throws Exception {
        for (String filter : List.of("only:entity:order:o-1", "only:entity:order:o-9", "hide:entity:order:o-1",
                "only:entity:order:(none)")) {
            StreamQuery q = StreamQuery.of("shop.orders,shop.refunds", null, null, "topic", null, new String[]{filter},
                    null, T0, T1);
            assertThat(run(sql.density(src, q, 60, T0, T1, READ))).as(filter).isEqualTo(run(sql.density(src, q, 60, T0, T1)));
            assertThat(run(sql.events(src, q, null, 100, null, List.of(), false, READ))).as(filter)
                    .isEqualTo(run(sql.events(src, q, null, 100, null, List.of(), false)));
        }
        StreamQuery plain = StreamQuery.of("shop.orders,shop.refunds", null, null, "topic", null, null, null, T0, T1);
        for (String id : List.of("o-1", "o-9")) {
            StreamFind find = StreamFind.parse("entity:" + id);
            assertThat(run(sql.events(src, plain, null, 100, find, ROUTED, false, READ))).as("find %s", id)
                    .isEqualTo(run(sql.events(src, plain, null, 100, find, ROUTED, false)));
        }
    }

    /**
     * Between the up-front locks and the transaction a recorder commits a batch: a new message naming o-9 (later than
     * every row the old up-front plan saw) and, on a topic newly routed to the type, a message naming o-1. The
     * transaction's own snapshot finds both: their entity rows are deleted, their general rows scrubbed, the new topic's
     * table locked before it is rewritten.
     */
    @Test
    void aBatchCommittedBeforeTheTransaction_isDeletedAndScrubbedTogether() throws Exception {
        service.setBeforeTransactionHook(() -> {
            try (Connection recorder = ((DuckDBConnection) conn).duplicate()) {
                message(recorder, "shop.orders", 9, "o-9", 600);
                message(recorder, "shop.refunds", 1, "o-1", 900);
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });

        assertThat(service.truncateEntityCassette("order", List.of("shop.orders"))).isEqualTo(4);

        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isZero();
        for (String table : List.of("general_shop_orders", "general_shop_refunds")) {
            assertThat(count("SELECT count(*) FROM lake.main." + table + " WHERE metadata.entities.order IS NOT NULL"))
                    .as(table).isZero();
        }
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders WHERE metadata IS NOT NULL"))
                .as("offset 3 names no order: kept").isOne();
        assertParity();
        for (String table : List.of("general_shop_orders", "general_shop_refunds")) {
            String target = CompactionLockManager.targetForLakeTable(table).orElseThrow();
            assertThat(locks.tryAcquireExclusive(target)).as("%s released", target).isTrue();
            locks.releaseExclusive(target);
        }
    }

    /** The newly routed topic's table is held by compaction when the transaction reaches it: 409, nothing changed. */
    @Test
    void aNewlyRoutedTopicsTableHeldByCompaction_isRefused_withNothingChanged() throws Exception {
        String refunds = CompactionLockManager.targetForLakeTable("general_shop_refunds").orElseThrow();
        service.setBeforeTransactionHook(() -> {
            try (Connection recorder = ((DuckDBConnection) conn).duplicate()) {
                message(recorder, "shop.refunds", 1, "o-1", 900);
                assertThat(locks.tryAcquireExclusive(refunds)).isTrue();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
        try {
            assertThatThrownBy(() -> service.truncateEntityCassette("order", List.of("shop.orders")))
                    .isInstanceOf(ConflictException.class).hasMessageContaining(refunds);
        } finally {
            locks.releaseExclusive(refunds);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isEqualTo(3);
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders WHERE metadata.entities.order IS NOT NULL"))
                .isEqualTo(2);
        assertParity();
    }

    /**
     * Entity-type delete, repeated after a 409 once its config (and mappings) are gone, with an entity table emptied by a
     * truncate while a general row still names the type (a quarantined write): scrubbing only the entity rows' topics
     * would miss it; the repeat scrubs every VARIANT general table, locking each one.
     */
    @Test
    void aRepeatedTypeDelete_withAnEmptyEntityTable_scrubsEveryGeneralTable() throws Exception {
        // the first delete: config removed, then 409 (compaction held a general table); nothing scrubbed or dropped
        String orders = CompactionLockManager.targetForLakeTable("general_shop_orders").orElseThrow();
        assertThat(locks.tryAcquireExclusive(orders)).isTrue();
        try {
            assertThatThrownBy(() -> service.scrubThenDrop("order", List.of("shop.orders"), false, () -> dropOrder()))
                    .isInstanceOf(ConflictException.class);
        } finally {
            locks.releaseExclusive(orders);
        }
        try (Statement st = conn.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_order");   // truncated meanwhile
        }
        DuckDBTestSupport.insertIndexedRow(conn, "shop.refunds", 0, 7, T0.plusSeconds(7), "k7", "{}", null, null,
                "{\"entities\":{\"order\":\"o-7\"},\"stamp\":\"" + S1 + "\"}", SCHEMA);   // no entity row

        // a repeat limited to the entity rows' topics (none) would leave every row naming the type
        String refunds = CompactionLockManager.targetForLakeTable("general_shop_refunds").orElseThrow();
        assertThat(locks.tryAcquireExclusive(refunds)).isTrue();
        try {
            assertThatThrownBy(() -> service.scrubThenDrop("order", List.of(), true, () -> dropOrder()))
                    .as("every table is locked: a busy one is refused").isInstanceOf(ConflictException.class)
                    .hasMessageContaining(refunds);
        } finally {
            locks.releaseExclusive(refunds);
        }

        service.scrubThenDrop("order", List.of(), true, () -> dropOrder());

        for (String table : List.of("general_shop_orders", "general_shop_refunds")) {
            assertThat(count("SELECT count(*) FROM lake.main." + table + " WHERE metadata.entities.order IS NOT NULL"))
                    .as(table).isZero();
        }
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders WHERE metadata IS NOT NULL"))
                .as("offset 3 names no order").isOne();
        assertThat(count("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'entity_order'")).isZero();
    }

    void dropOrder() throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE lake.main.entity_order");
        }
    }

    /** A repeat truncate deletes and scrubs nothing; the up-front tables include mapped topics with no entity rows. */
    @ParameterizedTest
    @ValueSource(strings = {"shop.orders", "shop.refunds"})
    void aRepeat_changesNothing(String mapped) throws Exception {
        assertThat(service.truncateEntityCassette("order", List.of(mapped))).isEqualTo(2);
        Map<String, Object> after = run(new SqlQuery("SELECT count(*) AS n FROM lake.main.general_shop_orders"
                + " WHERE metadata IS NOT NULL", List.of())).getFirst();

        assertThat(service.truncateEntityCassette("order", List.of(mapped))).isZero();
        assertThat(run(new SqlQuery("SELECT count(*) AS n FROM lake.main.general_shop_orders WHERE metadata IS NOT NULL",
                List.of())).getFirst()).isEqualTo(after);
        assertParity();
    }
}
