package com.joxette.bench;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class BenchStoreTest {

    @ParameterizedTest
    @EnumSource(LatencyProfile.class)
    void appliesTheProfileLatency(LatencyProfile profile) throws Exception {
        try (BenchStore store = BenchStore.start()) {
            String bucket = store.createBucket("latency-probe");
            store.putObject(bucket, "probe.bin", new byte[16]);
            store.apply(profile);
            store.headObject(bucket, "probe.bin"); // warm the connection path
            double[] ms = new double[5];
            for (int i = 0; i < ms.length; i++) {
                long t0 = System.nanoTime();
                store.headObject(bucket, "probe.bin");
                ms[i] = (System.nanoTime() - t0) / 1e6;
            }
            Arrays.sort(ms);
            double median = ms[2];
            assertThat(median).isGreaterThanOrEqualTo(profile.latencyMs() * 0.8);
            if (profile == LatencyProfile.P0) {
                assertThat(median).isLessThan(10.0);
            }
            assertThat(store.bucketBytes(bucket)).isEqualTo(16L);
        }
    }

    @Test
    void switchingToP0RemovesEveryToxic() throws Exception {
        try (BenchStore store = BenchStore.start()) {
            store.apply(LatencyProfile.P2);
            assertThat(store.toxicNames()).isNotEmpty();
            store.apply(LatencyProfile.P0);
            assertThat(store.toxicNames()).isEmpty();
        }
    }

    @Test
    void closeResetsToxics() {
        BenchStore store = BenchStore.start();
        store.apply(LatencyProfile.P1);
        assertThat(store.toxicNames()).isNotEmpty();
        AtomicReference<List<String>> seenAfterReset = new AtomicReference<>();
        store.close(seenAfterReset::set);
        assertThat(seenAfterReset.get()).isNotNull().isEmpty();
    }

    @Test
    void listsMoreThanOnePage() {
        try (BenchStore store = BenchStore.start()) {
            String bucket = store.createBucket("pages");
            for (int i = 0; i < 5; i++) {
                store.putObject(bucket, "o" + i, new byte[10 + i]);
            }
            assertThat(store.bucketBytes(bucket, 2)).isEqualTo(10 + 11 + 12 + 13 + 14);
        }
    }

    @Test
    void duckdbReadsAndWritesThroughTheProxy() throws Exception {
        try (BenchStore store = BenchStore.start();
             Connection c = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = c.createStatement()) {
            store.apply(LatencyProfile.P0);
            String bucket = store.createBucket("duck");
            st.execute("INSTALL httpfs");
            st.execute("LOAD httpfs");
            st.execute(store.duckdbSecretSql("bench"));
            st.execute("COPY (SELECT range AS i FROM range(100)) TO 's3://" + bucket + "/x.parquet' (FORMAT parquet)");
            try (ResultSet rs = st.executeQuery("SELECT count(*), sum(i) FROM read_parquet('s3://" + bucket + "/x.parquet')")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(100);
                assertThat(rs.getLong(2)).isEqualTo(4950);
            }
        }
    }
}
