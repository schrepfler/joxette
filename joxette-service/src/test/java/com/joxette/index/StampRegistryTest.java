package com.joxette.index;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class StampRegistryTest {

    @Test
    void loadsLazily_cachesForTheTtl_reloadsAfterInvalidate_andKeepsTheLastGoodSnapshotOnFailure() {
        AtomicInteger loads = new AtomicInteger();
        AtomicLong now = new AtomicLong();
        boolean[] fail = {false};
        StampRegistry registry = new StampRegistry(() -> {
            if (fail[0]) throw new IllegalStateException("catalog down");
            loads.incrementAndGet();
            return new StampRegistry.Snapshot(Map.of(), Map.of(), Map.of(), Set.of("general_t" + loads.get()));
        }, Duration.ofSeconds(30), now::get);

        assertThat(registry.current().variantTables()).containsExactly("general_t1");
        now.addAndGet(Duration.ofSeconds(29).toNanos());
        assertThat(registry.current().variantTables()).containsExactly("general_t1");
        now.addAndGet(Duration.ofSeconds(1).toNanos());
        assertThat(registry.current().variantTables()).containsExactly("general_t2");
        registry.invalidate();
        assertThat(registry.current().variantTables()).containsExactly("general_t3");

        fail[0] = true;
        registry.invalidate();
        assertThat(registry.current().variantTables()).containsExactly("general_t3");
    }
    @Test
    void aCallerArrivingDuringALoad_getsThePreviousSnapshotWithoutWaiting() throws Exception {
        java.util.concurrent.CountDownLatch loading = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        StampRegistry registry = new StampRegistry(() -> {
            loading.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new StampRegistry.Snapshot(Map.of(), Map.of(), Map.of(), Set.of("general_loaded"));
        });

        Thread first = Thread.startVirtualThread(registry::current);
        assertThat(loading.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(registry.current()).isSameAs(StampRegistry.Snapshot.EMPTY);
        release.countDown();
        first.join(Duration.ofSeconds(5));
        assertThat(registry.current().variantTables()).containsExactly("general_loaded");
    }
}
