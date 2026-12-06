package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.telemetry.read.support.TelemetryTestServer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class TelemetryQueryClientIT {

    @TempDir Path dir;
    TelemetryTestServer telemetry;

    @BeforeEach
    void start() throws Exception {
        telemetry = TelemetryTestServer.start(dir);
    }

    @AfterEach
    void stop() {
        telemetry.close();
    }

    private TelemetryQueryClient client(String endpoint, String token, Duration timeout) {
        return new TelemetryQueryClient(new TelemetryQueryClient.Settings(true, endpoint, token, timeout));
    }

    private static SqlQuery countByName(String name) {
        return new SqlQuery("SELECT count(*) FROM tel.tlake.main.otlp_metrics_sum WHERE name = " + SqlVariables.ref("name"),
                Map.of("name", name));
    }

    private static long count(TelemetryQueryClient client, String name) {
        return client.query(countByName(name), rs -> { rs.next(); return rs.getLong(1); });
    }

    private void exportCounter(String name) throws Exception {
        try (SdkMeterProvider meters = telemetry.meterProvider("it-node")) {
            meters.get("it").counterBuilder(name).build().add(1, Attributes.of(AttributeKey.stringKey("topic"), "t"));
            TelemetryTestServer.forceFlush(meters);
        }
        telemetry.flush();
    }

    @Test
    void readsTheLakeOverQuackWithBoundParameters() throws Exception {
        exportCounter("it.client.counter");
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5))) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(count(client, "it.client.counter")).isGreaterThanOrEqualTo(1));
            long snapshot = client.query(new SqlQuery("SELECT max(snapshot_id) FROM tel.tlake.snapshots()", Map.of()),
                    rs -> { rs.next(); return rs.getLong(1); });
            assertThat(snapshot).isPositive();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wrong-token-0123456789", ""})
    void aRejectedTokenIsUpstreamUnavailable(String token) {
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), token, Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> count(client, "x"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageStartingWith("Telemetry unavailable:");
        }
    }

    @Test
    void aDisabledClientIsUpstreamUnavailable() {
        try (TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                false, telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5)))) {
            assertThatThrownBy(() -> count(client, "x"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("joxette.telemetry.query.enabled");
        }
    }

    @Test
    void anUnreachableEndpointFailsWithinTheTimeout() throws Exception {
        int unused;
        try (ServerSocket s = new ServerSocket(0)) { unused = s.getLocalPort(); }
        try (TelemetryQueryClient client = client("localhost:" + unused, TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(1))) {
            long started = System.nanoTime();
            assertThatThrownBy(() -> count(client, "x")).isInstanceOf(UpstreamUnavailableException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(4));
        }
    }

    @Test
    void reattachesAfterTheServerRestarts() throws Exception {
        exportCounter("it.restart.counter");
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5))) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(count(client, "it.restart.counter")).isGreaterThanOrEqualTo(1));

            telemetry.stopServer();
            // quack_stop leaves an already-open keep-alive connection serving for one more request
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThatThrownBy(() -> count(client, "it.restart.counter")).isInstanceOf(UpstreamUnavailableException.class));

            telemetry.startServer();
            await().atMost(Duration.ofSeconds(30)).ignoreExceptions().untilAsserted(() ->
                    assertThat(count(client, "it.restart.counter")).isGreaterThanOrEqualTo(1));
        }
    }

    @Test
    void aSlowQueryTimesOutAndTheClientRecovers() {
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofMillis(200))) {
            SqlQuery slow = new SqlQuery("SELECT count(*) FROM range(10000000000) a, range(1000) b", Map.of());
            long started = System.nanoTime();
            assertThatThrownBy(() -> client.query(slow, rs -> { rs.next(); return rs.getLong(1); }))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out");
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));

            SqlQuery fast = new SqlQuery("SELECT 1", Map.of());
            await().atMost(Duration.ofSeconds(15)).ignoreExceptions().untilAsserted(() -> {
                long one = client.query(fast, rs -> { rs.next(); return rs.getLong(1); });
                assertThat(one).isEqualTo(1L);
            });
        }
    }
}
