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
}
