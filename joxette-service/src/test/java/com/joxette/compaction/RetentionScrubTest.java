package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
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
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Spec 8.3, task C3b on a real DuckLake catalog: when an entity type's retention is shorter than a routing topic's, the
 * entity rows retention deletes leave general rows behind whose {@code metadata.entities} still name them; retention
 * clears that metadata in the transaction that deletes the entity rows. Equal or longer entity retention scrubs nothing.
 */
class RetentionScrubTest {

    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\",\"payment\":\"VARCHAR\"},\"stamp\":\"VARCHAR\"}";
    static final Instant NOW = Instant.parse("2026-12-09T12:00:00Z");
    static final String TOPIC = "shop.orders";

    @TempDir
    Path dir;

    Connection conn;
    Connection retentionConn;
    SqlRecordingConnection lakeSql;
    CompactionLockManager locks;
    RetentionService service;

    void open(int inliningRowLimit, Integer orderDays, Integer topicDays) throws SQLException {
        open(inliningRowLimit, orderDays, topicDays, "both");
    }

    void open(int inliningRowLimit, Integer orderDays, Integer topicDays, String topicMode) throws SQLException {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', " + inliningRowLimit + ")");
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_shop_orders", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_payment", "VARIANT"));
        }
        config("INSERT INTO entity_type_configs (entity_type, bucket_count, retention_days) VALUES (?, 16, ?)", "order",
                orderDays);
        config("INSERT INTO entity_type_configs (entity_type, bucket_count, retention_days) VALUES (?, 16, ?)", "payment",
                null);
        config("INSERT INTO topic_configs (topic, mode, retention_days) VALUES (?, '" + topicMode + "', ?)", TOPIC,
                topicDays);
        stamp(TOPIC);   // the index has written to the topic (a stamp is registered before rows carry it)
        JoxetteProperties props = new JoxetteProperties();
        retentionConn = ((DuckDBConnection) conn).duplicate();
        lakeSql = SqlRecordingConnection.wrap(retentionConn);
        locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        service = new RetentionService(conn, lakeSql.connection(), new ConfigRepository(conn, props), props,
                new JoxetteMetrics(new SimpleMeterRegistry()), locks, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    void stamp(String topic) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO metadata_index_stamps (stamp, topic, config,"
                + " first_used_at, written_from) VALUES (?, ?, '{}', now(), now())")) {
            ps.setString(1, "s-" + topic);
            ps.setString(2, topic);
            ps.executeUpdate();
        }
    }

    void config(String sql, String name, Integer days) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            ps.setObject(2, days);
            ps.executeUpdate();
        }
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (retentionConn != null) retentionConn.close();
        if (conn != null) conn.close();
    }

    /** A message {@code age} ago: its general row (metadata naming {@code entities}) and its entity rows. */
    void message(long offset, Duration age, String entitiesJson, String... typeIdPairs) throws SQLException {
        Instant at = NOW.minus(age);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_shop_orders"
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, metadata, headers)"
                + " VALUES (?, ?, 0, ?, from_json(?, '" + SCHEMA + "')::VARIANT, [])")) {
            ps.setTimestamp(1, Timestamp.from(at));
            ps.setLong(2, offset);
            ps.setTimestamp(3, Timestamp.from(at.minusMillis(3)));
            ps.setString(4, entitiesJson == null ? null : "{\"entities\":" + entitiesJson + ",\"stamp\":\"s1\"}");
            ps.executeUpdate();
        }
        for (int i = 0; i < typeIdPairs.length; i += 2) {
            DuckDBTestSupport.insertEntityRow(conn, typeIdPairs[i], typeIdPairs[i + 1], 0, null, TOPIC, 0, offset,
                    at.minusMillis(3), at.plusMillis(2), null, null);
        }
    }

    void fixture() throws SQLException {
        message(1, Duration.ofDays(10), "{\"order\":\"o-1\"}", "order", "o-1");
        message(2, Duration.ofDays(10), "{\"order\":\"o-2\",\"payment\":\"p-1\"}", "order", "o-2", "payment", "p-1");
        message(3, Duration.ofDays(10), "{\"payment\":\"p-2\"}", "payment", "p-2");      // no order: left alone
        message(4, Duration.ofDays(3), "{\"order\":\"o-1\"}", "order", "o-1");
        message(5, Duration.ofHours(1), "{\"order\":\"o-1\"}", "order", "o-1");          // fresh
        message(6, Duration.ofDays(10), null, "order", "o-3");                           // never indexed
    }

    Map<Long, String> generalMetadata() throws SQLException {
        Map<Long, String> out = new LinkedHashMap<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_offset, CAST(metadata AS VARCHAR) FROM lake.main.general_shop_orders"
                     + " ORDER BY kafka_offset")) {
            while (rs.next()) out.put(rs.getLong(1), rs.getString(2));
        }
        return out;
    }

    long count(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    void runRetention() throws SQLException {
        RetentionRun run = service.beginRun(TriggerSource.MANUAL);
        service.executeRun(run.id());
        assertThat(service.getRunById(run.id()).status()).isEqualTo(RunStatus.COMPLETED);
    }

    List<String> scrubStatements() {
        return lakeSql.sql().stream().filter(s -> s.startsWith("UPDATE lake.main.general_")).toList();
    }

    @ParameterizedTest(name = "inlining row limit {0}, topic retention {1}")
    @CsvSource(nullValues = "null", value = {"0, 30", "2000, 30", "0, null", "2000, null"})
    void entityRetentionShorterThanTheTopics_clearsTheExpiredRowsMetadata_andARepeatRunTouchesNothing(
            int inliningRowLimit, Integer topicDays) throws Exception {
        open(inliningRowLimit, 7, topicDays);
        fixture();
        Map<Long, String> before = generalMetadata();

        runRetention();

        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).as("offsets 4 and 5 are within 7 days")
                .isEqualTo(2);
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment")).as("payment has no retention").isEqualTo(2);
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders")).as("the topic keeps its rows")
                .isEqualTo(6);
        Map<Long, String> after = generalMetadata();
        assertThat(after).containsEntry(1L, null).containsEntry(2L, null).containsEntry(6L, null)
                .containsEntry(3L, before.get(3L)).containsEntry(4L, before.get(4L)).containsEntry(5L, before.get(5L));
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders WHERE metadata IS NOT NULL"
                + " AND metadata.entities.order IS NOT NULL AND recorded_at < TIMESTAMPTZ '2026-12-02 12:00:00+00'"))
                .isZero();
        assertThat(scrubStatements()).hasSize(1);

        runRetention();

        assertThat(scrubStatements()).as("nothing left to scrub: no UPDATE at all").hasSize(1);
        assertThat(generalMetadata()).isEqualTo(after);
    }

    /** Caches of a type's rows (the SOL preview's pages) are told when retention deleted from it; types without it aren't. */
    @Test
    void entityRetention_publishesEntityRowsRemovedForTheTypesItRanOn() throws Exception {
        open(2000, 7, 30);
        fixture();
        List<Object> events = new java.util.ArrayList<>();
        service.setApplicationEventPublisher(events::add);

        runRetention();

        assertThat(events).containsExactly(new com.joxette.erasure.EntityRowsRemoved("order"));
    }

    /** Spec 2026-12-15 §3: the drain fallback rides out a busy drain (paused flushes, rebuild steps) for 3 minutes. */
    @Test
    void drainStartWaitIsThreeMinutes() {
        assertThat(RetentionService.DRAIN_START_TIMEOUT).isEqualTo(Duration.ofMinutes(3));
    }

    @Test
    void scrubClearsIxStamp_onlyOnTheScrubbedRows() throws Exception {
        open(2000, 7, 30);
        fixture();
        try (Statement st = conn.createStatement()) {
            st.execute("UPDATE lake.main.general_shop_orders SET ix_stamp = 's1' WHERE metadata IS NOT NULL");
        }

        runRetention();

        Map<Long, String> stamps = new LinkedHashMap<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_offset, ix_stamp FROM lake.main.general_shop_orders")) {
            while (rs.next()) stamps.put(rs.getLong(1), rs.getString(2));
        }
        assertThat(stamps.get(1L)).isNull();
        assertThat(stamps.get(2L)).isNull();
        assertThat(stamps.get(3L)).isEqualTo("s1");
        assertThat(stamps.get(4L)).isEqualTo("s1");
        assertThat(stamps.get(5L)).isEqualTo("s1");
        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders"
                + " WHERE ix_stamp IS NOT NULL AND metadata IS NULL")).isZero();
    }

    @Test
    void retentionScrubOnATableWithoutIxStamp_stillClearsMetadata() throws Exception {
        open(2000, 7, 30);
        fixture();
        try (Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE lake.main.general_shop_orders DROP COLUMN ix_stamp");
        }

        runRetention();

        assertThat(generalMetadata()).containsEntry(1L, null).containsEntry(2L, null);
        assertThat(generalMetadata().get(4L)).contains("o-1");
    }

    @ParameterizedTest(name = "order retention {0}, topic retention {1}")
    @CsvSource({"7, 7", "30, 7", "30, 30", "60, 30"})
    void equalOrLongerEntityRetention_scrubsNothing(int orderDays, int topicDays) throws Exception {
        open(2000, orderDays, topicDays);
        fixture();
        Map<Long, String> before = generalMetadata();

        runRetention();

        assertThat(scrubStatements()).isEmpty();
        Map<Long, String> after = generalMetadata();
        after.forEach((offset, metadata) -> assertThat(metadata).as("offset %d", offset).isEqualTo(before.get(offset)));
    }

    /**
     * Topic retention never runs on an entity_only topic, so a general table left from an earlier mode keeps its rows
     * whatever the topic's retention says: they are scrubbed even when the retentions are equal.
     */
    @Test
    void anEntityOnlyTopicsLeftoverGeneralTable_isScrubbed_evenWithEqualRetention() throws Exception {
        open(2000, 7, 7, "entity_only");
        fixture();

        runRetention();

        assertThat(count("SELECT count(*) FROM lake.main.general_shop_orders")).as("topic retention skipped it")
                .isEqualTo(6);
        assertThat(generalMetadata()).containsEntry(1L, null).containsEntry(2L, null);
        assertThat(generalMetadata().get(4L)).contains("o-1");
        assertThat(scrubStatements()).hasSize(1);
    }

    /**
     * A topic with no stamp was never written by the index: retention neither scans nor locks its general table (a
     * merge holding it doesn't make the type wait for the next run), and its rows are left alone.
     */
    @ParameterizedTest(name = "stamp registered with the index off: {0}")
    @ValueSource(booleans = {false, true})
    void aTopicWithoutAWrittenStamp_isNeitherScrubbedNorLocked(boolean registeredOnly) throws Exception {
        open(2000, 7, 30);
        fixture();
        try (Statement st = conn.createStatement()) {
            st.execute(registeredOnly ? "UPDATE metadata_index_stamps SET written_from = NULL"
                    : "DELETE FROM metadata_index_stamps");
        }
        Map<Long, String> before = generalMetadata();
        String target = CompactionLockManager.targetForLakeTable("general_shop_orders").orElseThrow();
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            runRetention();
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).as("deleted without waiting").isEqualTo(2);
        assertThat(scrubStatements()).isEmpty();
        assertThat(generalMetadata()).isEqualTo(before);
    }

    @Test
    void entityTypeIsSkipped_whileCompactionHoldsAGeneralTableItWouldScrub() throws Exception {
        open(2000, 7, 30);
        fixture();
        String target = CompactionLockManager.targetForLakeTable("general_shop_orders").orElseThrow();
        // the topic's own retention runs first and skips the table too; the entity rows must not go without the scrub
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            runRetention();
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isEqualTo(5);
        assertThat(generalMetadata().get(1L)).contains("o-1");

        runRetention();

        assertThat(count("SELECT count(*) FROM lake.main.entity_order")).isEqualTo(2);
        assertThat(generalMetadata()).containsEntry(1L, null);
    }

    /**
     * Shutdown interrupts retention while its drain fallback task is running: the task completes on the drain, and the
     * compaction locks it was started under stay held until it does (as GDPR erasure's do), not released by the
     * interrupted retention thread.
     */
    @Test
    void anInterruptedWaitForARunningDrainFallback_keepsTheLocksUntilTheTaskEnds() throws Exception {
        open(2000, 7, 30);
        fixture();
        JoxetteProperties props = new JoxetteProperties();
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        channel.start();
        try {
            // retention's own transaction always loses its commit race, so the type goes to the drain
            Connection conflicting = conflictingOnEntityDelete(lakeSql.connection());
            service = new RetentionService(conn, conflicting, new ConfigRepository(conn, props), props,
                    new JoxetteMetrics(new SimpleMeterRegistry()), locks, Clock.fixed(NOW, ZoneOffset.UTC), channel);
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            service.setDrainTaskHook(() -> {
                started.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            Thread retention = Thread.ofPlatform().start(() -> service.executeRun(beginRunQuietly()));
            try {
                assertThat(started.await(30, TimeUnit.SECONDS)).as("the fallback started on the drain").isTrue();
                retention.interrupt();
                retention.join(Duration.ofSeconds(30));
                assertThat(retention.isAlive()).as("the retention thread gave up waiting").isFalse();
                for (String held : List.of(CompactionLockManager.targetForEntityType("order"),
                        CompactionLockManager.targetForLakeTable("general_shop_orders").orElseThrow())) {
                    assertThat(locks.tryAcquireExclusive(held)).as("%s still held while the task runs", held).isFalse();
                }
            } finally {
                release.countDown();
            }
            for (String held : List.of(CompactionLockManager.targetForEntityType("order"),
                    CompactionLockManager.targetForLakeTable("general_shop_orders").orElseThrow())) {
                await().atMost(Duration.ofSeconds(30)).until(() -> locks.tryAcquireExclusive(held));
                locks.releaseExclusive(held);
            }
            assertThat(count("SELECT count(*) FROM lake.main.entity_order")).as("the drain task completed").isEqualTo(2);
        } finally {
            channel.stop();
        }
    }

    /** {@code target}, whose statements starting with {@code prefix} always fail as a lost commit race. */
    static Connection conflictingOn(Connection target, String prefix) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement") && args != null && args[0] instanceof String sql
                            && sql.startsWith(prefix)) {
                        PreparedStatement real = (PreparedStatement) method.invoke(target, args);
                        return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                                new Class<?>[]{PreparedStatement.class}, (p, m, a) -> {
                                    if (m.getName().equals("executeUpdate")) {
                                        throw new SQLException("TransactionContext Error: Failed to commit: Transaction conflict (test)");
                                    }
                                    try {
                                        return m.invoke(real, a);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
                    }
                    try {
                        return method.invoke(target, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    long beginRunQuietly() {
        try {
            return service.beginRun(TriggerSource.MANUAL).id();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /** {@code target}, whose entity-row DELETE always fails as a lost commit race. */
    static Connection conflictingOnEntityDelete(Connection target) {
        return conflictingOn(target, "DELETE FROM lake.main.entity_");
    }

    /**
     * Cost guard, run with {@code -Djoxette.perf=true}: 1M general rows over 60 days (one partition a day) flushed to
     * Parquet, every message routed to an order; order retention 30 days, topic 90. Prints the run with the scrub
     * (half the rows), the repeat run, and the files and bytes the scrub rewrote. Unindexed rows (metadata NULL) are the
     * baseline: the same run, whose UPDATE finds nothing to rewrite.
     */
    @ParameterizedTest(name = "indexed {0}")
    @ValueSource(booleans = {false, true})
    @EnabledIfSystemProperty(named = "joxette.perf", matches = "true")
    void cost_oneMillionRows_halfPastTheEntityCutoff(boolean indexed) throws Exception {
        open(2000, 30, 90);
        int rows = 1_000_000;
        try (Statement st = conn.createStatement()) {
            long stepMicros = Duration.ofDays(60).toNanos() / 1000 / rows;
            String at = "TIMESTAMPTZ '" + NOW + "' - to_microseconds(CAST(i AS BIGINT) * " + stepMicros + ")";
            st.execute("INSERT INTO lake.main.general_shop_orders (recorded_at, kafka_offset, kafka_partition,"
                    + " kafka_timestamp, kafka_value, metadata, headers) SELECT " + at + ", i, 0, " + at
                    + ", repeat('x', 200)::BLOB, " + (indexed ? "from_json('{\"entities\":{\"order\":\"o-' || (i % 50000) || '\"},"
                    + "\"stamp\":\"s1\"}', '" + SCHEMA + "')::VARIANT" : "NULL") + ", [] FROM range(" + rows + ") r(i)");
            st.execute("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, kafka_value, headers) SELECT " + at + ", 'o-' || (i % 50000),"
                    + " (i % 50000) % 16, '" + TOPIC + "', i, 0, " + at + ", repeat('x', 200)::BLOB, [] FROM range("
                    + rows + ") r(i)");
        }
        DuckDBTestSupport.flushInlinedData(conn);
        String files = "SELECT count(*) FROM ducklake_list_files('lake', 'general_shop_orders')";
        String bytes = "SELECT sum(file_size_bytes) FROM __ducklake_metadata_lake.ducklake_data_file f"
                + " JOIN __ducklake_metadata_lake.ducklake_table t USING (table_id) WHERE t.table_name = 'general_shop_orders'";
        long filesBefore = count(files);
        long bytesBefore = count(bytes);

        long start = System.nanoTime();
        runRetention();
        long firstMs = (System.nanoTime() - start) / 1_000_000;
        long scrubbed = indexed ? count("SELECT count(*) FROM lake.main.general_shop_orders WHERE metadata IS NULL") : 0;
        long filesAfter = count(files);
        long bytesAfter = count(bytes);

        start = System.nanoTime();
        runRetention();
        long repeatMs = (System.nanoTime() - start) / 1_000_000;

        System.out.printf("retention scrub cost (indexed %s): %d rows, %d scrubbed, first run %d ms, repeat run %d ms (%d UPDATEs total),"
                        + " general files %d -> %d, bytes written to the table's history %d -> %d%n",
                indexed, rows, scrubbed, firstMs, repeatMs, scrubStatements().size(), filesBefore, filesAfter, bytesBefore,
                bytesAfter);
        if (indexed) {
            assertThat(scrubbed).isEqualTo(count("SELECT count(*) FROM lake.main.general_shop_orders"
                    + " WHERE recorded_at < TIMESTAMPTZ '" + NOW.minus(Duration.ofDays(30)) + "'"));
        }
        assertThat(scrubStatements()).hasSize(1);
    }
}
