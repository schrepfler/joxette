package com.joxette.timeline;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class StreamQueryExecutorTest {

    static final SqlQuery SLOW = new SqlQuery(
            "SELECT sum(hash(a.range * b.range)) FROM range(200000) a, range(200000) b", List.of());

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
    void runsOnItsOwnDuplicateAndNeverWaitsForTheSharedMonitor() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 8)) {
            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = Thread.ofVirtual().start(() -> {
                synchronized (shared) {
                    held.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            held.await();
            Long n = executor.query(new SqlQuery("SELECT CAST(? AS BIGINT) + 1 AS n", List.of(41L)), rs -> {
                rs.next();
                return rs.getLong(1);
            });
            assertThat(n).isEqualTo(42L);
            release.countDown();
            holder.join();
        }
    }

    @Test
    void seesTheLakeCatalogAndTheMacros() throws Exception {
        DuckDBTestSupport.createGeneralCassetteTable(shared, "a");
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 8)) {
            Long n = executor.query(new SqlQuery(
                    "SELECT count(*) FROM lake.main.general_a WHERE headers_get(headers, 'x') IS NULL", List.of()), rs -> {
                rs.next();
                return rs.getLong(1);
            });
            assertThat(n).isZero();
        }
    }

    @Test
    void aSlowQueryTimesOutAsA503() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(300), 8)) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> executor.query(SLOW, rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out after 300 ms");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void waitingForASlotCountsTowardsTheTimeout() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(400), 1)) {
            CompletableFuture<Object> first = CompletableFuture.supplyAsync(() -> {
                try {
                    return executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                        awaitIgnoringInterrupts(release);   // holds the slot
                        return rs.next();
                    });
                } catch (RuntimeException e) {
                    return e;
                }
            });
            await().atMost(Duration.ofSeconds(2)).until(() -> executor.activeQueries() == 1);
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out");
            release.countDown();
            assertThat(first.get(5, TimeUnit.SECONDS)).isInstanceOf(UpstreamUnavailableException.class);
        }
    }

    @Test
    void sqlErrorsBecome503AndTypedExceptionsPassThrough() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 8)) {
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT * FROM lake.main.no_such_table", List.of()), rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("stream query failed")
                    .satisfies(e -> assertThat(e.getMessage()).doesNotContain("no_such_table").doesNotContain("SELECT"));
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                throw new ValidationException("bad");
            })).isInstanceOf(ValidationException.class);
        }
    }

    @Test
    void releasesSlotsAndConnections() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 2)) {
            for (int i = 0; i < 20; i++) executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next());
            assertThat(executor.activeQueries()).isZero();
        }
    }

    @Test
    void aQueryQueuedPastTheDeadlineReportsQueued() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(400), 1)) {
            CompletableFuture<Object> first = CompletableFuture.supplyAsync(() -> {
                try {
                    return executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                        awaitIgnoringInterrupts(release);   // holds the slot
                        return rs.next();
                    });
                } catch (RuntimeException e) {
                    return e;
                }
            });
            await().atMost(Duration.ofSeconds(2)).until(() -> executor.activeQueries() == 1);
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("queued");
            release.countDown();
            first.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void slotsAreReleasedAfterTimeoutsAndMapperFailures() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(300), 1)) {
            assertThatThrownBy(() -> executor.query(SLOW, rs -> rs.next())).isInstanceOf(UpstreamUnavailableException.class);
            await().atMost(Duration.ofSeconds(10)).until(() -> executor.activeQueries() == 0);
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                throw new IllegalStateException("boom");
            })).isInstanceOf(UpstreamUnavailableException.class);
            // the single slot must be free again
            Long n = executor.query(new SqlQuery("SELECT 7", List.of()), rs -> {
                rs.next();
                return rs.getLong(1);
            });
            assertThat(n).isEqualTo(7L);
        }
    }

    static void awaitIgnoringInterrupts(CountDownLatch latch) {
        while (latch.getCount() > 0) {
            try {
                latch.await();
            } catch (InterruptedException ignored) {
                // deliberately keep waiting
            }
        }
    }

    @Test
    void returnsWithinTheTimeoutEvenWhenTheTaskIsWedged() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(300), 2)) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                awaitIgnoringInterrupts(release);
                return rs.next();
            })).isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("running");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(1500));
            assertThat(executor.activeQueries()).isEqualTo(1);   // task still unfinished
            release.countDown();
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 0);
        }
    }

    @Test
    void queryAfterCloseIs503AndCloseCancelsRunningQueries() throws Exception {
        var executor = new StreamQueryExecutor(base, Duration.ofSeconds(10), 2);
        CompletableFuture<Object> running = CompletableFuture.supplyAsync(() -> {
            try {
                return executor.query(SLOW, rs -> rs.next());
            } catch (RuntimeException e) {
                return e;
            }
        });
        await().atMost(Duration.ofSeconds(2)).until(() -> executor.activeQueries() == 1);
        executor.close();
        assertThat(running.get(5, TimeUnit.SECONDS)).isInstanceOf(UpstreamUnavailableException.class);
        assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next()))
                .isInstanceOf(UpstreamUnavailableException.class);
    }

    @Test
    void boundTokenCancelsTheRunningStatement() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            CancelToken token = new CancelToken();
            long start = System.nanoTime();
            CompletableFuture<Throwable> running = CompletableFuture.supplyAsync(() -> {
                try {
                    TimelineRequests.bind(token, () -> executor.query(SLOW, rs -> rs.next()));
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);
            token.cancel();
            assertThat(running.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(10));
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 0);
        }
    }

    @Test
    void cancelBeforeStartSkipsTheStatement() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 1)) {
            CancelToken blockerToken = new CancelToken();
            CompletableFuture<Throwable> blocker = CompletableFuture.supplyAsync(() -> {
                try {
                    TimelineRequests.bind(blockerToken, () -> executor.query(SLOW, rs -> rs.next()));
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);

            CancelToken token = new CancelToken();
            java.util.concurrent.atomic.AtomicBoolean ran = new java.util.concurrent.atomic.AtomicBoolean();
            CompletableFuture<Throwable> queued = CompletableFuture.supplyAsync(() -> {
                try {
                    TimelineRequests.bind(token, () -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                        ran.set(true);
                        return rs.next();
                    }));
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.queuedQueries() == 1);
            token.cancel();
            assertThat(queued.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);

            blockerToken.cancel();
            assertThat(blocker.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 0 && executor.queuedQueries() == 0);
            assertThat(ran).isFalse();
        }
    }

    @Test
    void withoutABindingAnUnrelatedCancelDoesNotReachTheQuery() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(300), 2)) {
            CancelToken elsewhere = new CancelToken();
            elsewhere.cancel();
            // unbound: a fresh token per query, as before; the SLOW query runs into the executor's own timeout
            assertThat((Boolean) executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next())).isTrue();
            assertThatThrownBy(() -> executor.query(SLOW, rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("timed out after 300 ms");
        }
    }
}
