package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.BucketCreator;
import com.joxette.telemetry.server.support.FreePorts;
import com.joxette.telemetry.server.support.RustFSContainer;
import com.joxette.telemetry.server.support.TelemetryClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Path;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class TelemetryServerS3IT {

    @Container
    static RustFSContainer rustfs = new RustFSContainer();

    @TempDir Path dir;

    @Test
    void sealedDataLandsInTheS3DataPath() throws Exception {
        createBucket("joxette-telemetry");
        int quackPort = FreePorts.next();
        TelemetrySettings settings = TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", "s3://joxette-telemetry/lake/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + FreePorts.next(),
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789",
                "TELEMETRY_QUERY_TOKEN", "query-token-0123456789",
                "TELEMETRY_S3_ENDPOINT", rustfs.getS3URL(),
                "TELEMETRY_S3_ACCESS_KEY", rustfs.getUserName(),
                "TELEMETRY_S3_SECRET_KEY", rustfs.getPassword()));

        try (TelemetryServer server = TelemetryServer.start(settings)) {
            try (Statement st = server.connectionForTests().createStatement()) {
                st.execute("INSERT INTO tlake.main.otlp_traces (start_time_unix_nano, trace_id, span_id, name) "
                        + "VALUES (now()::TIMESTAMP, 'aaaa', 'bbbb', 'joxette.s3-probe')");
                st.execute("CALL ducklake_flush_inlined_data('tlake')");
            }
            try (Statement st = server.connectionForTests().createStatement();
                 var rs = st.executeQuery("SELECT count(*) FROM glob('s3://joxette-telemetry/lake/**/*.parquet')")) {
                rs.next();
                assertThat(rs.getLong(1)).isPositive();
            }
            try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, "query-token-0123456789")) {
                await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(client.strings("SELECT name FROM tel.tlake.main.otlp_traces"))
                                .containsExactly("joxette.s3-probe"));
            }
        }
    }

    private static void createBucket(String bucket) {
        BucketCreator.create(rustfs.getS3URL(), rustfs.getUserName(), rustfs.getPassword(), bucket);
    }
}
