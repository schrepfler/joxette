package com.joxette.bench;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;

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
    void closeResetsToxics() throws Exception {
        try (BenchStore first = BenchStore.start()) {
            first.apply(LatencyProfile.P1);
            assertThat(first.toxicNames()).isNotEmpty();
        }
        try (BenchStore second = BenchStore.start()) {
            assertThat(second.toxicNames()).isEmpty();
        }
    }
}
