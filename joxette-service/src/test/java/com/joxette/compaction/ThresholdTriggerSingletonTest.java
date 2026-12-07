package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A threshold run requested while the cron run is in progress is turned away by the compaction
 * singleton, and accepted once the cron run has finished.
 */
class ThresholdTriggerSingletonTest {

    private ActorTestKit kit;
    private CompactionService service;
    private final CountDownLatch releaseCronRun = new CountDownLatch(1);
    private final AtomicBoolean cronRunStarted = new AtomicBoolean();

    @BeforeEach
    void setUp() throws Exception {
        kit = ActorTestKit.create();
        service = mock(CompactionService.class);
        when(service.beginRun(any(), any())).thenAnswer(inv -> run(inv.getArgument(0)));
        AtomicBoolean firstRun = new AtomicBoolean(true);
        doAnswer(inv -> {
            if (firstRun.getAndSet(false)) {
                cronRunStarted.set(true);
                releaseCronRun.await();
            }
            return null;
        }).when(service).executeRun(anyLong(), any(), any());
    }

    @AfterEach
    void tearDown() {
        releaseCronRun.countDown();
        kit.shutdownTestKit();
    }

    @Test
    void thresholdTrigger_isBusyDuringTheCronRun_andAcceptedAfterIt() throws Exception {
        var props = new JoxetteProperties();
        props.getCompaction().setSchedule("* * * * * *"); // the cron fires within a second
        var singleton = kit.spawn(CompactionSingletonActor.create(service, props,
                Executors.newVirtualThreadPerTaskExecutor()));
        var trigger = new SingletonThresholdCompactionTrigger(singleton, kit.system());

        await().atMost(Duration.ofSeconds(10)).untilTrue(cronRunStarted);
        verify(service).beginRun(eq(TriggerSource.SCHEDULED), isNull());

        assertThat(trigger.trigger(List.of("fixture"))).isEqualTo(ThresholdCompactionTrigger.Outcome.BUSY);

        releaseCronRun.countDown();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(trigger.trigger(List.of("fixture"))).isEqualTo(ThresholdCompactionTrigger.Outcome.ACCEPTED));
        verify(service, atLeastOnce()).beginRun(TriggerSource.THRESHOLD, List.of("fixture"));
    }

    @Test
    void cronFiringDuringAThresholdRun_runsAsSoonAsTheThresholdRunFinishes() throws Exception {
        // Cron fires exactly once, ~3 s from now; a threshold run is already in progress then.
        LocalDateTime fireAt = LocalDateTime.now().plusSeconds(3).withNano(0);
        var props = new JoxetteProperties();
        props.getCompaction().setSchedule(fireAt.getSecond() + " " + fireAt.getMinute() + " " + fireAt.getHour()
                + " " + fireAt.getDayOfMonth() + " " + fireAt.getMonthValue() + " *");
        var singleton = kit.spawn(CompactionSingletonActor.create(service, props,
                Executors.newVirtualThreadPerTaskExecutor()));
        var trigger = new SingletonThresholdCompactionTrigger(singleton, kit.system());

        assertThat(trigger.trigger(List.of("fixture"))).isEqualTo(ThresholdCompactionTrigger.Outcome.ACCEPTED);
        await().atMost(Duration.ofSeconds(5)).untilTrue(cronRunStarted); // the threshold run is blocked
        await().atMost(Duration.ofSeconds(10)).until(() -> LocalDateTime.now().isAfter(fireAt.plusSeconds(1)));
        verify(service, never()).beginRun(eq(TriggerSource.SCHEDULED), any());

        releaseCronRun.countDown();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                verify(service).beginRun(eq(TriggerSource.SCHEDULED), isNull()));
        verify(service).executeRun(anyLong(), isNull(), eq(TriggerSource.SCHEDULED));
    }

    @Test
    void compactionDisabled_singletonSchedulesNoCronRuns() throws Exception {
        var props = new JoxetteProperties();
        props.getCompaction().setEnabled(false);
        props.getCompaction().setSchedule("* * * * * *");
        kit.spawn(CompactionSingletonActor.create(service, props, Executors.newVirtualThreadPerTaskExecutor()));

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                verify(service, never()).beginRun(any(), any()));
    }

    private static CompactionRun run(TriggerSource source) {
        return new CompactionRun(source.ordinal() + System.nanoTime(), Instant.now(), null, RunStatus.RUNNING,
                source, null, 0, 0, 0, 0, null);
    }
}
