package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.telemetry.read.support.TelemetryTestServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A query that ignores both cancel and interrupt (the mapper parks uninterruptibly, standing in
 * for a native read that never returns) holds its attachment's lock forever. The client must
 * drop that attachment on timeout so later queries attach afresh instead of queueing behind it.
 */
class TelemetryQueryClientWedgeTest {

    @TempDir Path dir;

    private static final SqlQuery ONE = new SqlQuery("SELECT 1", Map.of());

    @Test
    void aWedgedQueryDoesNotBlockLaterQueries() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean wedged = new AtomicBoolean();
        try (TelemetryTestServer telemetry = TelemetryTestServer.start(dir);
             TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                     true, telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(2)))) {
            try {
                assertThatThrownBy(() -> client.query(ONE, rs -> {
                    wedged.set(true);
                    boolean interrupted = false;
                    while (release.getCount() > 0) {
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            interrupted = true;   // swallow: ignore cancel
                        }
                    }
                    if (interrupted) Thread.currentThread().interrupt();
                    return null;
                })).isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("timed out")
                        .hasMessageContaining("(running)");
                assertThat(wedged).isTrue();

                // the holder is still stuck on the old attachment's lock; this one attaches afresh
                await().atMost(Duration.ofSeconds(20)).ignoreExceptions().untilAsserted(() ->
                        assertThat(client.<Long>query(ONE, rs -> { rs.next(); return rs.getLong(1); }).longValue()).isEqualTo(1L));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void aHangingAttachIsAnOutageNotAQueuedTimeout() throws Exception {
        // a server that accepts TCP connections and never answers: ATTACH blocks on it
        try (java.net.ServerSocket blackhole = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
             TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                     true, "127.0.0.1:" + blackhole.getLocalPort(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(2)))) {
            for (int i = 0; i < 2; i++) {   // the second call waits on the attach lock held by the first attach
                assertThatThrownBy(() -> client.query(ONE, rs -> null))
                        .isInstanceOf(UpstreamUnavailableException.class)
                        .isNotInstanceOf(TelemetryQueuedTimeoutException.class)
                        .hasMessageContaining("timed out")
                        .hasMessageContaining("(attach)");
            }
        }
    }

    @Test
    void aQueryQueuedBehindAFailingHolderReattachesAndSucceeds() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        // own threads, not the common pool, which other tests in a full suite can keep busy
        try (TelemetryTestServer telemetry = TelemetryTestServer.start(dir);
             TelemetryQueryClient client = client(telemetry, Duration.ofSeconds(20));
             var threads = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            assertThat(client.<Long>query(ONE, rs -> { rs.next(); return rs.getLong(1); })).isEqualTo(1L);
            Object first = client.currentAttachment();

            var holder = java.util.concurrent.CompletableFuture.runAsync(() -> client.query(ONE, rs -> {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new java.sql.SQLException("holder fails");
            }), threads);
            java.util.concurrent.CompletableFuture<Long> queued;
            try {
                await().atMost(Duration.ofSeconds(10)).until(() -> client.currentLock().isLocked());
                // only now: started together, the second query could take the lock first, finish, and never queue
                queued = java.util.concurrent.CompletableFuture.supplyAsync(
                        () -> client.<Long>query(ONE, rs -> { rs.next(); return rs.getLong(1); }), threads);
                await().atMost(Duration.ofSeconds(10)).until(() -> client.currentLock().hasQueuedThreads());
            } finally {
                release.countDown();   // never leave the holder blocked: closing the executor waits for it
            }

            await().atMost(Duration.ofSeconds(20)).until(queued::isDone);
            assertThat(queued.get()).isEqualTo(1L);
            assertThat(holder).isCompletedExceptionally();
            assertThat(client.currentAttachment()).isNotNull().isNotSameAs(first);
        }
    }

    @Test
    void aQueryThatTimesOutWhileQueuedKeepsTheHealthyAttachment() throws Exception {
        try (TelemetryTestServer telemetry = TelemetryTestServer.start(dir);
             TelemetryQueryClient client = client(telemetry, Duration.ofSeconds(1))) {
            assertThat(client.<Long>query(ONE, rs -> { rs.next(); return rs.getLong(1); })).isEqualTo(1L);
            Object attachment = client.currentAttachment();
            var lock = client.currentLock();

            lock.lock();   // stands in for a slow but healthy holder
            try {
                assertThatThrownBy(() -> client.query(ONE, rs -> null))
                        .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("(queued)");
                assertThat(client.currentAttachment()).isSameAs(attachment);
            } finally {
                lock.unlock();
            }
            assertThat(client.<Long>query(ONE, rs -> { rs.next(); return rs.getLong(1); })).isEqualTo(1L);
            assertThat(client.currentAttachment()).isSameAs(attachment);
        }
    }

    private static TelemetryQueryClient client(TelemetryTestServer telemetry, Duration timeout) {
        return new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                true, telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, timeout));
    }
}
