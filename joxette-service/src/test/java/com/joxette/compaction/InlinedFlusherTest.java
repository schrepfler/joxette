package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Every inlined-data flush takes the table's compaction lock and skips a table whose lock is held, so a transaction
 * holding it (a chunk apply, a GDPR delete) never loses a delete file to the flush. Real DuckLake catalog.
 */
class InlinedFlusherTest {

    private static final String INSTANCE = "flusher-test";

    @TempDir
    Path dir;

    private Connection conn;
    private CompactionLockManager locks;
    private JoxetteProperties props;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        exec("CALL lake.set_option('data_inlining_row_limit', 1000)");
        for (String t : List.of("general_alpha", "general_beta")) {
            exec("CREATE TABLE IF NOT EXISTS lake.main." + t + " (recorded_at TIMESTAMPTZ, kafka_offset BIGINT, "
                    + "kafka_partition INTEGER, kafka_timestamp TIMESTAMPTZ)");
            exec("INSERT INTO lake.main." + t + " SELECT now(), i, 0, now() FROM range(20) r(i)");
        }
        props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        props.getCompaction().getEntity().setLookbackDays(0);
        props.getCompaction().getGeneral().setEnabled(false);
        DuckDBTestSupport.registerLiveInstance(conn, INSTANCE);
        locks = new CompactionLockManager(conn, 120, INSTANCE, DuckDBTestSupport.newInstanceRegistry(conn));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (conn != null) conn.close();
    }

    @Test
    void flush_skipsATableWhoseLockIsHeld_andFlushesTheOthers() throws Exception {
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isPositive();
        assertThat(locks.tryAcquireExclusive("topic:general_alpha")).isTrue();
        InlinedFlusher.FlushResult result;
        try {
            result = new InlinedFlusher(locks).flush(conn, List.of("general_alpha", "general_beta"));
        } finally {
            locks.releaseExclusive("topic:general_alpha");
        }

        assertThat(result.skippedLocked()).containsExactly("general_alpha");
        assertThat(result.failed()).isEmpty();
        assertThat(result.rowsFlushed()).isEqualTo(20);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isEqualTo(20);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_beta")).isZero();
        assertThat(locks.tryAcquireExclusive("topic:general_beta")).as("flush released its lock").isTrue();
        locks.releaseExclusive("topic:general_beta");
    }

    private static final String CONFLICT = "TransactionContext Error: Transaction conflict - attempting to "
            + "commit a transaction that conflicts with a concurrent commit";

    /** Real flush, but the first {@code failures} attempts throw {@code error}; counts attempts. */
    private InlinedFlusher.FlushCall failingFirst(int failures, String error, AtomicInteger attempts) {
        return (c, table) -> {
            if (attempts.incrementAndGet() <= failures) throw new SQLException(error);
            return realFlush(c, table);
        };
    }

    private long realFlush(Connection c, String table) throws SQLException {
        try (Statement st = c.createStatement();
             java.sql.ResultSet rs = st.executeQuery(
                     "CALL ducklake_flush_inlined_data('lake', table_name => '" + table + "')")) {
            long rows = 0;
            while (rs.next()) rows += rs.getLong("rows_flushed");
            return rows;
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void flush_retriesACommitConflict_insideOneLockHold(int conflicts) throws Exception {
        CompactionLockManager spied = spy(locks);
        AtomicInteger attempts = new AtomicInteger();
        InlinedFlusher.FlushResult result = new InlinedFlusher(spied, failingFirst(conflicts, CONFLICT, attempts))
                .flush(conn, List.of("general_alpha"));

        assertThat(result.failed()).isEmpty();
        assertThat(result.conflictRetries()).isEqualTo(conflicts);
        assertThat(result.rowsFlushed()).isEqualTo(20);
        assertThat(attempts).hasValue(conflicts + 1);
        verify(spied, times(1)).tryAcquireExclusive("topic:general_alpha");
        verify(spied, times(1)).releaseExclusive("topic:general_alpha");
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
    }

    @Test
    void flush_givesUpAfterMaxAttempts_leavingRowsInlined() throws Exception {
        CompactionLockManager spied = spy(locks);
        AtomicInteger attempts = new AtomicInteger();
        InlinedFlusher.FlushResult result = new InlinedFlusher(spied,
                failingFirst(Integer.MAX_VALUE, CONFLICT, attempts)).flush(conn, List.of("general_alpha"));

        assertThat(result.failed()).containsExactly("general_alpha");
        assertThat(result.conflictRetries()).isEqualTo(InlinedFlusher.MAX_ATTEMPTS - 1);
        assertThat(attempts).hasValue(InlinedFlusher.MAX_ATTEMPTS);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isEqualTo(20);
        verify(spied, times(1)).releaseExclusive("topic:general_alpha");
    }

    @Test
    void flush_doesNotRetryANonConflictError() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        InlinedFlusher.FlushResult result = new InlinedFlusher(locks,
                failingFirst(Integer.MAX_VALUE, "IO Error: boom", attempts)).flush(conn, List.of("general_alpha"));

        assertThat(result.failed()).containsExactly("general_alpha");
        assertThat(result.conflictRetries()).isZero();
        assertThat(attempts).hasValue(1);
    }

    @Test
    void flush_doesNotRetryAfterOneSlowConflictingAttempt() throws Exception {
        CompactionLockManager spied = spy(locks);
        AtomicInteger attempts = new AtomicInteger();
        long[] now = {0};
        InlinedFlusher.FlushCall slow = (c, table) -> {
            attempts.incrementAndGet();
            now[0] += 2_000_000_000L; // the losing attempt took RETRY_IF_ATTEMPT_UNDER
            throw new SQLException(CONFLICT);
        };
        InlinedFlusher.FlushResult result = new InlinedFlusher(spied, slow, () -> now[0])
                .flush(conn, List.of("general_alpha"));

        assertThat(attempts).hasValue(1);
        assertThat(result.conflictRetries()).isZero();
        assertThat(result.failed()).containsExactly("general_alpha");
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isEqualTo(20);
        verify(spied, times(1)).releaseExclusive("topic:general_alpha");
    }

    @Test
    void flush_stopsRetryingOnceTheTotalRetryTimeWouldExceedTheCap() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        long[] now = {0};
        // every clock read advances 1.9 s: each attempt looks fast (1.9 s) but the table's total time grows
        InlinedFlusher.FlushCall conflicting = (c, table) -> {
            attempts.incrementAndGet();
            throw new SQLException(CONFLICT);
        };
        InlinedFlusher.FlushResult result = new InlinedFlusher(locks, conflicting, () -> now[0] += 1_900_000_000L)
                .flush(conn, List.of("general_alpha"));

        assertThat(attempts.get()).isLessThan(InlinedFlusher.MAX_ATTEMPTS).isEqualTo(3);
        assertThat(result.conflictRetries()).isEqualTo(2);
        assertThat(result.failed()).containsExactly("general_alpha");
    }

    @Test
    void flush_onInterrupt_stopsTheRemainingTables_andRestoresTheFlag() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        InlinedFlusher.FlushCall interrupting = (c, table) -> {
            attempts.incrementAndGet();
            Thread.currentThread().interrupt();
            throw new SQLException(CONFLICT);
        };
        try {
            InlinedFlusher.FlushResult result = new InlinedFlusher(locks, interrupting)
                    .flush(conn, List.of("general_alpha", "general_beta"));

            assertThat(attempts).hasValue(1);
            assertThat(result.failed()).containsExactly("general_alpha");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_beta")).isEqualTo(20);
        } finally {
            Thread.interrupted();
        }
    }

    /** Always loses a commit conflict, each attempt advancing {@code now} by 2 s (a slow loser); counts attempts. */
    private static InlinedFlusher.FlushCall slowLoser(long[] now, AtomicInteger attempts) {
        return (c, table) -> {
            attempts.incrementAndGet();
            now[0] += 2_000_000_000L;
            throw new SQLException(CONFLICT);
        };
    }

    /** A paused flush that really flushes on {@code conn}, taking {@code tookMs} on the fake clock; counts calls. */
    private InlinedFlusher.PausedFlush pausedTaking(long[] now, long[] tookMs, AtomicInteger calls) {
        return table -> {
            calls.incrementAndGet();
            now[0] += tookMs[0] * 1_000_000L;
            return realFlush(conn, table);
        };
    }

    @Test
    void flush_afterASlowLostConflict_flushesWithRecordingPaused_andPausesFirstWhileThatStaysSlow() throws Exception {
        CompactionLockManager spied = spy(locks);
        long[] now = {0};
        long[] tookMs = {3_000};
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger paused = new AtomicInteger();
        InlinedFlusher flusher = new InlinedFlusher(spied, slowLoser(now, attempts), () -> now[0]);
        flusher.setPausedFlush(pausedTaking(now, tookMs, paused));

        InlinedFlusher.FlushResult first = flusher.flush(conn, List.of("general_alpha"));
        assertThat(first.failed()).isEmpty();
        assertThat(first.rowsFlushed()).isEqualTo(20);
        assertThat(first.pausedFlushes()).isEqualTo(1);
        assertThat(attempts).hasValue(1);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
        verify(spied, times(1)).releaseExclusive("topic:general_alpha");

        // the paused flush took 3 s: the next flush pauses straight away, no unpaused attempt
        exec("INSERT INTO lake.main.general_alpha SELECT now(), i, 0, now() FROM range(20) r(i)");
        InlinedFlusher.FlushResult second = flusher.flush(conn, List.of("general_alpha"));
        assertThat(second.rowsFlushed()).isEqualTo(20);
        assertThat(second.pausedFlushes()).isEqualTo(1);
        assertThat(attempts).as("no unpaused attempt").hasValue(1);

        // that one was fast: the third goes back to an unpaused attempt first
        tookMs[0] = 100;
        exec("INSERT INTO lake.main.general_alpha SELECT now(), i, 0, now() FROM range(20) r(i)");
        flusher.flush(conn, List.of("general_alpha"));
        tookMs[0] = 100;
        exec("INSERT INTO lake.main.general_alpha SELECT now(), i, 0, now() FROM range(20) r(i)");
        flusher.flush(conn, List.of("general_alpha"));
        assertThat(attempts).as("unpaused again after a fast paused flush").hasValue(2);
        assertThat(paused).hasValue(4);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
    }

    /** Spec 2026-12-15 §4: a slow paused flush says how many data files had pending deletes (read before the pause). */
    @Test
    void aSlowPausedFlush_logsTheDataFilesWithPendingDeletes() throws Exception {
        realFlush(conn, "general_alpha");   // one data file
        exec("DELETE FROM lake.main.general_alpha WHERE kafka_offset < 3");   // inlined deletions on it
        exec("INSERT INTO lake.main.general_alpha SELECT now(), i, 0, now() FROM range(100, 120) r(i)");
        long[] now = {0};
        InlinedFlusher flusher = new InlinedFlusher(locks, slowLoser(now, new AtomicInteger()), () -> now[0]);
        flusher.setPausedFlush(pausedTaking(now, new long[] {3_000}, new AtomicInteger()));
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(InlinedFlusher.class);
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> appender =
                new ch.qos.logback.core.read.ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            flusher.flush(conn, List.of("general_alpha"));
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(appender.list).filteredOn(e -> e.getLevel() == ch.qos.logback.classic.Level.INFO)
                .extracting(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .anySatisfy(m -> assertThat(m).contains("with recording paused for 3000 ms")
                        .contains("(1 data files had pending deletes)"));
        assertThat(CassetteCatalogStats.pendingDeleteFiles(conn, "general_alpha")).as("flushed").isZero();
    }

    @Test
    void flush_afterFastRetriesRunOut_flushesWithRecordingPaused() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger paused = new AtomicInteger();
        InlinedFlusher flusher = new InlinedFlusher(locks, failingFirst(Integer.MAX_VALUE, CONFLICT, attempts));
        flusher.setPausedFlush(pausedTaking(new long[1], new long[1], paused));

        InlinedFlusher.FlushResult result = flusher.flush(conn, List.of("general_alpha"));

        assertThat(attempts).hasValue(InlinedFlusher.MAX_ATTEMPTS);
        assertThat(result.conflictRetries()).isEqualTo(InlinedFlusher.MAX_ATTEMPTS - 1);
        assertThat(result.pausedFlushes()).isEqualTo(1);
        assertThat(result.failed()).isEmpty();
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
    }

    @Test
    void flush_aFailedPausedFlush_leavesTheRowsInlined_andReleasesTheLock() throws Exception {
        CompactionLockManager spied = spy(locks);
        long[] now = {0};
        InlinedFlusher flusher = new InlinedFlusher(spied, slowLoser(now, new AtomicInteger()), () -> now[0]);
        flusher.setPausedFlush(table -> {
            throw new SQLException("the paused flush of " + table + " could not be queued: full");
        });

        InlinedFlusher.FlushResult result = flusher.flush(conn, List.of("general_alpha", "general_beta"));

        assertThat(result.failed()).containsExactly("general_alpha", "general_beta");
        assertThat(result.pausedFlushes()).as("only paused flushes that ran count").isZero();
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isEqualTo(20);
        verify(spied, times(1)).releaseExclusive("topic:general_alpha");
    }

    @Test
    void flush_aNonConflictError_doesNotFallBackToAPausedFlush() throws Exception {
        AtomicInteger paused = new AtomicInteger();
        InlinedFlusher flusher = new InlinedFlusher(locks,
                failingFirst(Integer.MAX_VALUE, "IO Error: boom", new AtomicInteger()));
        flusher.setPausedFlush(pausedTaking(new long[1], new long[1], paused));

        InlinedFlusher.FlushResult result = flusher.flush(conn, List.of("general_alpha"));

        assertThat(result.failed()).containsExactly("general_alpha");
        assertThat(paused).hasValue(0);
    }

    @Test
    void viaWriteChannel_flushesOnTheDrain_whenTheUnpausedFlushLoses() throws Exception {
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        channel.start();
        try {
            long[] now = {0};
            InlinedFlusher flusher = new InlinedFlusher(locks, slowLoser(now, new AtomicInteger()), () -> now[0]);
            flusher.setPausedFlush(InlinedFlusher.viaWriteChannel(channel));

            InlinedFlusher.FlushResult result = flusher.flush(conn, List.of("general_alpha"));

            assertThat(result.failed()).isEmpty();
            assertThat(result.pausedFlushes()).isEqualTo(1);
            assertThat(result.rowsFlushed()).isEqualTo(20);
            assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
        } finally {
            channel.stop();
        }
    }

    @Test
    void viaWriteChannel_aStoppedChannel_failsTheFlush() throws Exception {
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        channel.start();
        channel.stop();
        long[] now = {0};
        InlinedFlusher flusher = new InlinedFlusher(locks, slowLoser(now, new AtomicInteger()), () -> now[0]);
        flusher.setPausedFlush(InlinedFlusher.viaWriteChannel(channel));

        InlinedFlusher.FlushResult result = flusher.flush(conn, List.of("general_alpha"));

        assertThat(result.failed()).containsExactly("general_alpha");
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isEqualTo(20);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** A started channel whose drain is held by a maintenance task until the returned latch is counted down. */
    private DuckLakeWriteChannel channelWithBusyDrain(CountDownLatch release, CountDownLatch busy) throws Exception {
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        channel.start();
        channel.submitMaintenance("hold the drain", c -> {
            busy.countDown();
            awaitQuietly(release);
            return 0L;
        });
        assertThat(busy.await(10, TimeUnit.SECONDS)).isTrue();
        return channel;
    }

    @Test
    void awaitPaused_aTaskThatDoesNotStartInTime_isWithdrawn() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        DuckLakeWriteChannel channel = channelWithBusyDrain(release, new CountDownLatch(1));
        AtomicInteger ran = new AtomicInteger();
        try {
            DuckLakeWriteChannel.MaintenanceTask<Long> task = channel.submitMaintenance("flush",
                    c -> (long) ran.incrementAndGet());
            assertThatThrownBy(() -> InlinedFlusher.awaitPaused(task, "general_alpha", 200))
                    .isInstanceOf(SQLException.class).hasMessageContaining("did not start");
            release.countDown();
            DuckLakeWriteChannel.MaintenanceTask<Long> probe = channel.submitMaintenance("probe", c -> 1L);
            assertThat(probe.result().get(10, TimeUnit.SECONDS)).isEqualTo(1L);
            assertThat(ran).as("withdrawn: never runs").hasValue(0);
        } finally {
            release.countDown();
            channel.stop();
        }
    }

    @Test
    void awaitPaused_interruptedBeforeTheTaskStarts_withdrawsItAndRethrows() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        DuckLakeWriteChannel channel = channelWithBusyDrain(release, new CountDownLatch(1));
        AtomicInteger ran = new AtomicInteger();
        try {
            DuckLakeWriteChannel.MaintenanceTask<Long> task = channel.submitMaintenance("flush",
                    c -> (long) ran.incrementAndGet());
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            Thread waiter = Thread.ofVirtual().start(() -> {
                try {
                    InlinedFlusher.awaitPaused(task, "general_alpha", 60_000);
                } catch (Throwable t) {
                    thrown.set(t);
                }
            });
            await().atMost(Duration.ofSeconds(10)).until(() -> waiter.getState() == Thread.State.TIMED_WAITING);
            waiter.interrupt();
            waiter.join(10_000);
            assertThat(thrown.get()).isInstanceOf(InterruptedException.class);
            release.countDown();
            DuckLakeWriteChannel.MaintenanceTask<Long> probe = channel.submitMaintenance("probe", c -> 1L);
            assertThat(probe.result().get(10, TimeUnit.SECONDS)).isEqualTo(1L);
            assertThat(ran).hasValue(0);
        } finally {
            release.countDown();
            channel.stop();
        }
    }

    @Test
    void awaitPaused_interruptedWhileTheTaskRuns_waitsForItsEnd_andRestoresTheFlag() throws Exception {
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        channel.start();
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            DuckLakeWriteChannel.MaintenanceTask<Long> task = channel.submitMaintenance("flush", c -> {
                running.countDown();
                awaitQuietly(release);
                return 7L;
            });
            assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
            AtomicLong rows = new AtomicLong(-1);
            AtomicBoolean flagAfter = new AtomicBoolean();
            Thread waiter = Thread.ofVirtual().start(() -> {
                try {
                    rows.set(InlinedFlusher.awaitPaused(task, "general_alpha", 60_000));
                    flagAfter.set(Thread.currentThread().isInterrupted());
                } catch (Exception e) {
                    rows.set(-2);
                }
            });
            await().atMost(Duration.ofSeconds(10)).until(() -> waiter.getState() == Thread.State.TIMED_WAITING);
            waiter.interrupt();
            await().atMost(Duration.ofSeconds(10)).until(() -> waiter.getState() == Thread.State.WAITING);
            assertThat(waiter.isAlive()).as("still waiting for the running task").isTrue();
            release.countDown();
            waiter.join(10_000);
            assertThat(rows).hasValue(7);
            assertThat(flagAfter).isTrue();
        } finally {
            release.countDown();
            channel.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void config_pausedFallbackFollowsTheSwitch(boolean enabled) {
        props.getCompaction().setPausedFlushEnabled(enabled);
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        InlinedFlusher flusher = new InlinedFlusherConfig().inlinedFlusher(locks, channel,
                new JoxetteMetrics(new SimpleMeterRegistry()), props);
        assertThat(flusher.pausedFlush() != null).isEqualTo(enabled);
    }

    @Test
    void lakeMainTables_listsTheLakeTables() throws Exception {
        assertThat(InlinedFlusher.lakeMainTables(conn)).contains("general_alpha", "general_beta");
    }

    @Test
    void compactTopicCassette_flushesOnlyItsGeneralTable_andSkipsItWhileLocked() throws Exception {
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        CassetteLifecycleService lifecycle = new CassetteLifecycleService(conn, props,
                new ConfigRepository(conn, props), Optional.empty(), coordinator, new ObjectMapper(), locks, channel,
                new EntityIndexScrubService(conn, locks));

        assertThat(locks.tryAcquireExclusive("topic:general_alpha")).isTrue();
        try {
            lifecycle.compactTopicCassette("alpha");
        } finally {
            locks.releaseExclusive("topic:general_alpha");
        }
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).as("locked: skipped").isEqualTo(20);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_beta")).as("other topic untouched")
                .isEqualTo(20);

        lifecycle.compactTopicCassette("alpha");
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_beta")).isEqualTo(20);
    }

    @Test
    void cronRun_leavesALockedTablesRowsInlined_butFlushesTheOthers() throws Exception {
        CompactionService svc = new CompactionService(conn, props, new ConfigRepository(conn, props),
                new JoxetteMetrics(new SimpleMeterRegistry()), locks);
        assertThat(locks.tryAcquireExclusive("topic:general_alpha")).isTrue();
        try {
            svc.runScheduled();
        } finally {
            locks.releaseExclusive("topic:general_alpha");
        }

        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isEqualTo(20);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_beta")).isZero();
    }

    /** Entity tables of two types, 20 inlined rows each, and a lifecycle service over the same catalog. */
    private CassetteLifecycleService lifecycleWithEntityTables() throws Exception {
        for (String t : List.of("order", "payment")) {
            DuckDBTestSupport.createEntityTable(conn, t);
            exec("INSERT INTO lake.main.entity_" + t + " (entity_id, bucket, topic, kafka_offset, kafka_partition, "
                    + "kafka_timestamp) SELECT 'e' || i, 0, 't', i, 0, now() FROM range(20) r(i)");
            exec("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('" + t + "', 16)");
        }
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        return new CassetteLifecycleService(conn, props, new ConfigRepository(conn, props), Optional.empty(),
                coordinator, new ObjectMapper(), locks, channel, new EntityIndexScrubService(conn, locks));
    }

    @Test
    void perTypeRebuild_keepsALockedTablesRowsInlined_butFlushesTheOther() throws Exception {
        CassetteLifecycleService lifecycle = lifecycleWithEntityTables();
        try (Connection reroute = ((org.duckdb.DuckDBConnection) conn).duplicate()) {
            assertThat(locks.tryAcquireExclusive("entity:order")).isTrue();
            try {
                lifecycle.rebuildKnownEntities(Set.of("order", "payment"), reroute);
            } finally {
                locks.releaseExclusive("entity:order");
            }
        }
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "entity_order")).isEqualTo(20);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "entity_payment")).isZero();
    }

    @Test
    void fullRebuild_keepsALockedTablesRowsInlined_butFlushesTheOthers() throws Exception {
        CassetteLifecycleService lifecycle = lifecycleWithEntityTables();
        assertThat(locks.tryAcquireExclusive("entity:order")).isTrue();
        try {
            lifecycle.rebuildKnownEntities();
        } finally {
            locks.releaseExclusive("entity:order");
        }
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "entity_order")).isEqualTo(20);
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "entity_payment")).isZero();
        assertThat(CassetteCatalogStats.inlinedRowCount(conn, "general_alpha")).isZero();
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
