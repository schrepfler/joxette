package com.joxette.timeline;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class StreamQueryExecutorDeadlineTest {

    static final SqlQuery SLOW = StreamQueryExecutorTest.SLOW;

    Connection shared;
    Connection base;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        base = ((DuckDBConnection) shared).duplicate();
    }

    @AfterEach
    void tearDown() throws Exception {
        base.close();
        shared.close();
    }

    @Test
    void statementsShareOneCallerDeadline() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            Deadline deadline = Deadline.in(Duration.ofMillis(500));
            assertThat((Boolean) executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(), deadline, new CancelToken())).isTrue();
            long start = System.nanoTime();
            // the executor's own 30 s timeout does not apply: what is left of the caller's 500 ms does
            assertThatThrownBy(() -> executor.query(SLOW, rs -> rs.next(), deadline, new CancelToken()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out after 500 ms");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void anExpiredDeadlineFailsAtOnce() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            Deadline gone = new Deadline(System.nanoTime() - 1, Duration.ofMillis(10));
            assertThat(gone.expired()).isTrue();
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(), gone, new CancelToken()))
                    .isInstanceOf(UpstreamUnavailableException.class);
        }
    }

    @Test
    void theCancelTokenCancelsARunningStatement() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            CancelToken token = new CancelToken();
            CompletableFuture<Throwable> running = CompletableFuture.supplyAsync(() -> {
                try {
                    executor.query(SLOW, rs -> rs.next(), Deadline.in(Duration.ofSeconds(30)), token);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);
            token.cancel();
            assertThat(running.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
        }
    }

    @Test
    void aTokenCancelledBeforehandRunsNothing() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            CancelToken token = new CancelToken();
            token.cancel();
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(),
                    Deadline.in(Duration.ofSeconds(1)), token)).isInstanceOf(QueryCancelledException.class);
            assertThat(executor.activeQueries()).isZero();
        }
    }

    @Test
    void listenersRunOnceAndCanUnregister() {
        CancelToken token = new CancelToken();
        int[] calls = {0, 0};
        token.onCancel(() -> calls[0]++);
        Runnable unregister = token.onCancel(() -> calls[1]++);
        unregister.run();
        token.cancel();
        token.cancel();
        assertThat(calls).containsExactly(1, 0);
        token.onCancel(() -> calls[1]++);   // already cancelled: runs at once
        assertThat(calls[1]).isEqualTo(1);
    }

    @Test
    void theCancelTokenCancelsAQueuedQueryWithoutTakingASlot() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 1)) {
            CancelToken blockerToken = new CancelToken();
            CompletableFuture<Throwable> blocker = runAsync(executor, SLOW, blockerToken);
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);

            CancelToken queuedToken = new CancelToken();
            CompletableFuture<Throwable> queued = runAsync(executor, new SqlQuery("SELECT 1", List.of()), queuedToken);
            // cancel only once it waits in the pool's queue, past the pre-submit token check
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.queuedQueries() == 1);
            queuedToken.cancel();
            assertThat(queued.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
            assertThat(executor.activeQueries()).isEqualTo(1);

            blockerToken.cancel();
            assertThat(blocker.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
            // the single slot is free again
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 0);
            assertThat((Boolean) executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(),
                    Deadline.in(Duration.ofSeconds(5)), new CancelToken())).isTrue();
        }
    }

    @Test
    void theCancelTokenStopsAMapperIteratingRows() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 1)) {
            CancelToken token = new CancelToken();
            CountDownLatch firstRow = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<Throwable> seenByMapper = new AtomicReference<>();
            CompletableFuture<Throwable> running = CompletableFuture.supplyAsync(() -> {
                try {
                    executor.query(new SqlQuery("SELECT range FROM range(1000000)", List.of()), rs -> {
                        try {
                            long n = 0;
                            while (rs.next()) {
                                if (n++ == 0) {
                                    firstRow.countDown();
                                    // a busy mapper: future.cancel(true)'s interrupt does not stop it
                                    awaitIgnoringInterrupts(release);
                                }
                            }
                            return n;
                        } catch (SQLException e) {
                            seenByMapper.set(e);
                            throw e;
                        }
                    }, Deadline.in(Duration.ofSeconds(30)), token);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            assertThat(firstRow.await(5, TimeUnit.SECONDS)).isTrue();
            token.cancel();
            assertThat(running.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
            release.countDown();
            // the mapper's next row fails instead of walking the rest, and the single slot is free again
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 0);
            assertThat(seenByMapper.get()).isInstanceOf(SQLException.class).hasMessage("cancelled");
            assertThat((Boolean) executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(),
                    Deadline.in(Duration.ofSeconds(5)), new CancelToken())).isTrue();
        }
    }

    @Test
    void aFailingListenerDoesNotStopTheOthers() {
        CancelToken token = new CancelToken();
        int[] calls = {0};
        token.onCancel(() -> {
            throw new IllegalStateException("boom");
        });
        token.onCancel(() -> calls[0]++);
        token.onCancel(() -> {
            throw new IllegalStateException("boom again");
        });
        token.cancel();
        assertThat(calls[0]).isEqualTo(1);
        assertThat(token.isCancelled()).isTrue();
    }

    @Test
    void httpTimeoutFollowsWhatIsLeftOfACallerDeadline() {
        SqlQuery setting = new SqlQuery("SELECT current_setting('http_timeout')::BIGINT", List.of());
        StreamQueryExecutor.RowMapper<Long> read = rs -> {
            rs.next();
            return rs.getLong(1);
        };
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(7), 2)) {
            // the 2-arg form: the executor's full timeout, as before
            assertThat(executor.query(setting, read)).isEqualTo(7L);
            // a 30 s budget with 3 s left: 3 (rounded up), not 30
            Deadline mostlySpent = new Deadline(System.nanoTime() + Duration.ofMillis(2500).toNanos(), Duration.ofSeconds(30));
            assertThat(executor.query(setting, read, mostlySpent, new CancelToken())).isEqualTo(3L);
        }
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (latch.getCount() > 0 && System.nanoTime() - stop < 0) {
            try {
                latch.await(stop - System.nanoTime(), TimeUnit.NANOSECONDS);
            } catch (InterruptedException ignored) {
                // keep waiting
            }
        }
    }

    private static CompletableFuture<Throwable> runAsync(StreamQueryExecutor executor, SqlQuery q, CancelToken token) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                executor.query(q, rs -> rs.next(), Deadline.in(Duration.ofSeconds(30)), token);
                return null;
            } catch (Throwable t) {
                return t;
            }
        });
    }
}
