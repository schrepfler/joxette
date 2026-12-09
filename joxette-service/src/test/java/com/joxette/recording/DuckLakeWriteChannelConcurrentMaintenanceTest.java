package com.joxette.recording;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.api.error.ConflictException;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.RetentionRun;
import com.joxette.compaction.RetentionService;
import com.joxette.compaction.RunStatus;
import com.joxette.compaction.TriggerSource;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The recorder's real write path ({@link DuckLakeWriteChannel}: per batch an autocommit general INSERT, then the entity
 * INSERT, on the writers' own connections) on a real DuckLake catalog, while maintenance deletes from and updates the
 * same tables: a commit race the recorder loses is retried at once, the sink never leaves HEALTHY, and no row is lost.
 */
class DuckLakeWriteChannelConcurrentMaintenanceTest {

    static final String TOPIC = "shop.orders";
    static final String GENERAL = "lake.main.general_shop_orders";
    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\",\"payment\":\"VARCHAR\"},\"stamp\":\"VARCHAR\"}";
    static final int PER_BATCH = 10;
    static final long RECORDER_OFFSETS = 10_000_000L;

    @TempDir
    Path dir;

    Connection conn;
    Connection retentionConn;
    DuckLakeWriteChannel channel;
    SimpleMeterRegistry meters;
    ListAppender<ILoggingEvent> channelLog;

    void open() throws SQLException {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', 2000)");   // the production default
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_shop_orders", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_payment", "VARIANT"));
            // 200 orders erased later, 40 days old, indexed; each also carries a payment (7-day retention below)
            String at = "TIMESTAMPTZ '2026-10-30 00:00:00+00' + to_seconds(CAST(i AS BIGINT))";
            st.execute("INSERT INTO " + GENERAL + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp,"
                    + " metadata, headers) SELECT " + at + ", i, 0, " + at + ", from_json('{\"entities\":{\"order\":\"e-'"
                    + " || (i % 200) || '\",\"payment\":\"p-' || i || '\"},\"stamp\":\"s1\"}', '" + SCHEMA
                    + "')::VARIANT, [] FROM range(2000) r(i)");
            st.execute("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, headers) SELECT " + at + ", 'e-' || (i % 200), 0, '" + TOPIC
                    + "', i, 0, " + at + ", [] FROM range(2000) r(i)");
            st.execute("INSERT INTO lake.main.entity_payment (recorded_at, entity_id, bucket, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, headers) SELECT " + at + ", 'p-' || i, 0, '" + TOPIC
                    + "', i, 0, " + at + ", [] FROM range(2000) r(i)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count, retention_days) VALUES"
                    + " ('payment', 16, 7), ('order', 1, NULL)");   // one bucket: the fixture's orders are in bucket 0
            // the index wrote to the topic (stamp s1), so erasures and retention scrub its general rows
            st.execute("INSERT INTO metadata_index_stamps (stamp, topic, config, first_used_at) VALUES ('s1', '" + TOPIC
                    + "', '{}', now())");
        }
        meters = new SimpleMeterRegistry();
        JoxetteProperties props = new JoxetteProperties();
        channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), new JoxetteMetrics(meters));
        channel.start();
        channelLog = new ListAppender<>();
        channelLog.start();
        ((Logger) LoggerFactory.getLogger(DuckLakeWriteChannel.class)).addAppender(channelLog);
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (channelLog != null) ((Logger) LoggerFactory.getLogger(DuckLakeWriteChannel.class)).detachAppender(channelLog);
        if (channel != null) channel.stop();
        if (retentionConn != null) retentionConn.close();
        if (conn != null) conn.close();
    }

    /** A recorder submitting a batch through the channel every {@code periodMs} (0: back to back). */
    final class Recorder implements AutoCloseable {
        final AtomicLong batches = new AtomicLong();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
        private long offset = RECORDER_OFFSETS;

        Recorder(long periodMs) {
            scheduler.scheduleWithFixedDelay(this::writeOne, 0, Math.max(periodMs, 1), TimeUnit.MILLISECONDS);
        }

        private void writeOne() {
            if (failure.get() != null) return;
            try {
                channel.submit(batch(offset));
                batches.incrementAndGet();
                offset += PER_BATCH;
            } catch (Throwable t) {
                failure.set(t);
            }
        }

        @Override
        public void close() throws InterruptedException {
            if (scheduler.isShutdown()) return;
            scheduler.shutdown();
            assertThat(scheduler.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
    }

    static WriteBatch batch(long firstOffset) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        List<WriteBatch.EntityWriteItem> items = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (int i = 0; i < PER_BATCH; i++) {
            long offset = firstOffset + i;
            byte[] value = ("{\"order\":\"o-live\",\"n\":" + offset + "}").getBytes(StandardCharsets.UTF_8);
            records.add(new ConsumerRecord<>(TOPIC, 0, offset, "k", value));
            items.add(new WriteBatch.EntityWriteItem(
                    List.of(new EntityRoute("order", "o-live", MessageRouter.computeBucket("order", "o-live", 16), null, TOPIC)),
                    new KafkaMessage(TOPIC, 0, offset, now, "k", value, List.of())));
        }
        return WriteBatch.of(TOPIC, records, records, new ArrayList<>(Collections.nCopies(PER_BATCH, (String) null)), items);
    }

    long count(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    double conflicts() {
        Counter c = meters.find("joxette.write.commit_conflicts").tag("topic", TOPIC).counter();
        return c == null ? 0 : c.count();
    }

    void assertSinkStayedHealthyAndLostNothing(Recorder recorder) throws SQLException {
        assertThat(recorder.failure.get()).isNull();
        assertThat(channel.getSinkState()).isEqualTo(DuckLakeWriteChannel.SinkState.HEALTHY);
        assertThat(channelLog.list).noneMatch(e -> e.getLevel().isGreaterOrEqual(Level.WARN)
                && e.getFormattedMessage().contains("DEGRADED"));
        long written = recorder.batches.get() * PER_BATCH;
        assertThat(count("SELECT count(*) FROM " + GENERAL + " WHERE kafka_offset >= " + RECORDER_OFFSETS))
                .as("general rows, none lost and none written twice").isEqualTo(written);
        assertThat(count("SELECT count(DISTINCT kafka_offset) FROM lake.main.entity_order WHERE entity_id = 'o-live'"))
                .as("entity rows, none lost").isEqualTo(written);
    }

    /**
     * Smoke test on a real catalog: another connection (as retention, compaction or another process would) deletes from
     * and updates the recorder's tables every 7 ms. The recorder loses commit races; each is retried at once and counted,
     * the sink stays HEALTHY. (The retry budget itself is proven deterministically by
     * {@link DuckLakeWriteChannelDrainResilienceTest}; a zero-gap adversary loop could, under CPU starvation, win more
     * races in a row than any budget allows, which no production adversary does.)
     */
    @Test
    void aWriteThatLosesACommitRace_isRetriedAtOnce_withoutDegradingTheSink() throws Exception {
        open();
        Connection other = ((DuckDBConnection) conn).duplicate();
        AtomicLong maintenanceRuns = new AtomicLong();
        AtomicLong next = new AtomicLong();
        ScheduledExecutorService adversary = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
        adversary.scheduleWithFixedDelay(() -> {
            long i = next.getAndIncrement();
            try (Statement st = other.createStatement()) {
                st.execute("BEGIN TRANSACTION");
                st.execute("UPDATE " + GENERAL + " SET metadata = NULL WHERE kafka_offset = " + (i % 2000)
                        + " AND metadata IS NOT NULL");
                st.execute("DELETE FROM lake.main.entity_payment WHERE kafka_offset = " + (i % 2000));
                st.execute("COMMIT");
                maintenanceRuns.incrementAndGet();
            } catch (SQLException e) {
                try (Statement st = other.createStatement()) {
                    st.execute("ROLLBACK");
                } catch (SQLException ignored) {
                    // nothing open
                }
            }
        }, 0, 7, TimeUnit.MILLISECONDS);
        try (Recorder recorder = new Recorder(10)) {
            await().atMost(Duration.ofSeconds(60)).until(() -> conflicts() >= 2 || recorder.failure.get() != null
                    || channel.getSinkState() != DuckLakeWriteChannel.SinkState.HEALTHY);
            recorder.close();
            adversary.shutdown();
            assertThat(adversary.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
            assertSinkStayedHealthyAndLostNothing(recorder);
        } finally {
            adversary.shutdownNow();
            other.close();
        }
        assertThat(maintenanceRuns.get()).isPositive();
        assertThat(conflicts()).as("the recorder did lose commit races").isGreaterThanOrEqualTo(2);
    }

    /**
     * Spec 8.3 erasures go through the channel's drain VT (no in-process append interleaves) and a retention run
     * scrubs on its own connection, both while recorders write: the sink never leaves HEALTHY, no recorder row is lost,
     * every erasure completes and leaves its id unfindable in the index. Retention's transaction runs on its own
     * connection, so back-to-back appends can keep it losing commit races; it then runs once on the drain thread and
     * completes. A run may still skip the type while an erasure holds the general table's lock; the next run does it.
     */
    @ParameterizedTest(name = "recorder period {0} ms")
    @ValueSource(longs = {0, 100})
    void erasuresAndARetentionScrub_whileRecordersWrite(long periodMs) throws Exception {
        open();
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        CompactionLockManager locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        CassetteLifecycleService lifecycle = new CassetteLifecycleService(conn, props, new ConfigRepository(conn, props),
                Optional.empty(), null, new ObjectMapper(), locks, channel,
                new com.joxette.index.EntityIndexScrubService(conn, locks));
        retentionConn = ((DuckDBConnection) conn).duplicate();
        RetentionService retention = new RetentionService(conn, retentionConn, new ConfigRepository(conn, props), props,
                new JoxetteMetrics(new SimpleMeterRegistry()), locks, Clock.fixed(Instant.parse("2026-12-09T00:00:00Z"),
                ZoneOffset.UTC), channel);

        ListAppender<ILoggingEvent> retentionLog = new ListAppender<>();
        retentionLog.start();
        Logger retentionLogger = (Logger) LoggerFactory.getLogger(RetentionService.class);
        retentionLogger.addAppender(retentionLog);
        int erased = 20;
        AtomicReference<RetentionRun> lastRun = new AtomicReference<>();
        try (Recorder recorder = new Recorder(periodMs)) {
            await().atMost(Duration.ofSeconds(10)).until(() -> recorder.batches.get() >= 2);
            // retention runs until it got past every payment row (a run skips the type while an erasure holds the
            // general table's compaction lock, or when its commit keeps conflicting), at most `runs` times
            int runs = 20;
            Thread retentionThread = Thread.ofVirtual().start(() -> {
                for (int r = 0; r < runs; r++) {
                    try {
                        RetentionRun run = retention.beginRun(TriggerSource.MANUAL);
                        retention.executeRun(run.id());
                        lastRun.set(retention.getRunById(run.id()));
                        if (count("SELECT count(*) FROM lake.main.entity_payment") == 0) return;
                    } catch (SQLException e) {
                        throw new IllegalStateException(e);
                    }
                }
            });
            for (int i = 0; i < erased; i++) {
                String id = "e-" + i;
                // a 409 (retention holds a general table's lock, or commit conflicts with it ran out) changes nothing;
                // the operator repeats the request
                await().atMost(Duration.ofSeconds(60)).ignoreException(ConflictException.class)
                        .until(() -> lifecycle.deleteEntityFromCassette("order", id) == 10);
            }
            assertThat(retentionThread.join(Duration.ofSeconds(300))).isTrue();
            long after = recorder.batches.get();
            await().atMost(Duration.ofSeconds(10)).until(() -> recorder.batches.get() >= after + 2);
            recorder.close();
            assertSinkStayedHealthyAndLostNothing(recorder);
        }
        RetentionRun retentionRun = lastRun.get();
        assertThat(retentionRun.status()).isEqualTo(RunStatus.COMPLETED);
        retentionLogger.detachAppender(retentionLog);
        assertThat(count("SELECT count(*) FROM lake.main.entity_payment")).as("payment rows past 7 days").isZero();
        if (periodMs == 0) {
            assertThat(retentionLog.list).as("back to back, retention's own commits starve; the drain runs it")
                    .anyMatch(e -> e.getFormattedMessage().contains("once on the write channel's drain thread"));
        }
        assertThat(count("SELECT count(*) FROM " + GENERAL + " g WHERE metadata IS NOT NULL AND kafka_offset < 2000"
                + " AND NOT EXISTS (SELECT 1 FROM lake.main.entity_payment x WHERE x.kafka_offset = g.kafka_offset)"))
                .as("no general row still names a deleted payment").isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id IN"
                + " (SELECT 'e-' || i FROM range(" + erased + ") r(i))")).isZero();
        assertThat(count("SELECT count(*) FROM lake.main.entity_order WHERE entity_id LIKE 'e-%'"))
                .isEqualTo(2000 - erased * 10L);
    }
}
