package com.joxette.telemetry.read;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class VirtualThreadTickSchedulerTest {

    BackgroundTaskRegistry registry;
    VirtualThreadTickScheduler scheduler;

    @BeforeEach
    void setUp() {
        registry = new BackgroundTaskRegistry();
        registry.start();
        scheduler = new VirtualThreadTickScheduler(registry);
    }

    @AfterEach
    void tearDown() {
        registry.stop();
    }

    @Test
    void ticksImmediatelyThenPeriodicallyUntilCancelled() {
        AtomicInteger ticks = new AtomicInteger();
        TickScheduler.Handle handle = scheduler.schedule("t", Duration.ofMillis(10), ticks::incrementAndGet);

        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(ticks.get()).isGreaterThanOrEqualTo(3));
        assertThat(registry.getRunningTasks()).extracting(BackgroundTaskRegistry.TaskHandle::name).contains("t");

        handle.cancel();
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(registry.getRunningTasks()).isEmpty());
    }

    @Test
    void aThrowingTickDoesNotEndTheLoop() {
        AtomicInteger ticks = new AtomicInteger();
        TickScheduler.Handle handle = scheduler.schedule("boom", Duration.ofMillis(100), () -> {
            ticks.incrementAndGet();
            throw new IllegalStateException("boom");
        });

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(ticks.get()).isGreaterThanOrEqualTo(3));
        handle.cancel();
    }
}
