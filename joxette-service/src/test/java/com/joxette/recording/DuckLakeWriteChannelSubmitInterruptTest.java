package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DuckLakeWriteChannel#submitMaintenance} interrupted while queueing can't tell whether the drain already took
 * the task: a task that hasn't started is withdrawn (it never runs) and the interrupt rethrown; a started one is returned
 * with the interrupt flag set, so the caller's wait takes its "still running" path and keeps its locks.
 */
class DuckLakeWriteChannelSubmitInterruptTest {

    @Test
    void aTaskThatHasNotStarted_isWithdrawn_andTheInterruptRethrown() throws Exception {
        AtomicBoolean ran = new AtomicBoolean();
        DuckLakeWriteChannel.MaintenanceTask<Boolean> task =
                new DuckLakeWriteChannel.MaintenanceTask<>("test", c -> ran.getAndSet(true));
        InterruptedException interrupt = new InterruptedException("test");

        assertThatThrownBy(() -> DuckLakeWriteChannel.afterInterruptedSubmit(task, interrupt)).isSameAs(interrupt);

        task.runOn(null);   // the drain reaches it later
        assertThat(ran).isFalse();
        assertThat(task.result()).isCancelled();
    }

    @Test
    void aStartedTask_isReturned_withTheInterruptFlagSet() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DuckLakeWriteChannel.MaintenanceTask<Boolean> task = new DuckLakeWriteChannel.MaintenanceTask<>("test", c -> {
            started.countDown();
            try {
                return release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        });
        Thread drain = Thread.ofVirtual().start(() -> task.runOn(null));
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        try {
            assertThat(DuckLakeWriteChannel.afterInterruptedSubmit(task, new InterruptedException("test"))).isSameAs(task);
            assertThat(Thread.interrupted()).as("the flag is restored (and cleared here)").isTrue();
            assertThat(task.cancelIfNotStarted()).isFalse();
        } finally {
            release.countDown();
        }
        assertThat(task.result().get(10, TimeUnit.SECONDS)).isTrue();
        drain.join();
    }

    /**
     * On a real channel, a submit from an interrupted thread either returns the task (it runs) or throws, and then the
     * work never runs: a marker queued afterwards completes first, so a withdrawn task would have been reached by then.
     */
    @Test
    void onARealChannel_anInterruptedSubmitNeverLeavesAnUnaccountedTask() throws Exception {
        Connection conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        channel.start();
        try {
            AtomicBoolean ran = new AtomicBoolean();
            AtomicReference<Object> outcome = new AtomicReference<>();
            Thread submitter = Thread.ofPlatform().start(() -> {
                Thread.currentThread().interrupt();
                try {
                    outcome.set(channel.submitMaintenance("test", c -> ran.getAndSet(true)));
                } catch (InterruptedException e) {
                    outcome.set(e);
                }
            });
            submitter.join();
            assertThat(channel.submitMaintenance("marker", c -> true).result().get(10, TimeUnit.SECONDS)).isTrue();
            if (outcome.get() instanceof DuckLakeWriteChannel.MaintenanceTask<?> task) {
                task.result().get(10, TimeUnit.SECONDS);
                assertThat(ran).isTrue();
            } else {
                assertThat(outcome.get()).isInstanceOf(InterruptedException.class);
                assertThat(ran).as("a withdrawn task never runs").isFalse();
            }
        } finally {
            channel.stop();
            conn.close();
        }
    }
}
