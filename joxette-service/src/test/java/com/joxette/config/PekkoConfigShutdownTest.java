package com.joxette.config;

import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.telemetry.TelemetryShutdownFlush;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Field;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

/**
 * The span flush must be the last step of {@link PekkoConfig#shutdown()}: recorders, the write
 * channel and Pekko (which runs compaction) all produce spans while they stop.
 */
class PekkoConfigShutdownTest {

    @Test
    void shutdown_flushesSpansAfterRecordersAndWriteChannelStop() {
        RecordingCoordinator recordingCoordinator = mock(RecordingCoordinator.class);
        DuckLakeWriteChannel writeChannel = mock(DuckLakeWriteChannel.class);
        TelemetryShutdownFlush flush = mock(TelemetryShutdownFlush.class);
        PekkoConfig config = pekkoConfig(recordingCoordinator, writeChannel, flush);

        config.shutdown();

        InOrder order = inOrder(recordingCoordinator, writeChannel, flush);
        order.verify(recordingCoordinator).stopAll();
        order.verify(writeChannel).stop();
        order.verify(flush).flush();
    }

    @Test
    void shutdown_flushesEvenWhenEarlierStepsFail() {
        RecordingCoordinator recordingCoordinator = mock(RecordingCoordinator.class);
        DuckLakeWriteChannel writeChannel = mock(DuckLakeWriteChannel.class);
        TelemetryShutdownFlush flush = mock(TelemetryShutdownFlush.class);
        doThrow(new IllegalStateException("boom")).when(recordingCoordinator).stopAll();
        doThrow(new IllegalStateException("boom")).when(writeChannel).stop();

        pekkoConfig(recordingCoordinator, writeChannel, flush).shutdown();

        org.mockito.Mockito.verify(flush).flush();
    }

    /**
     * A non-lazy injection point makes Spring record PekkoConfig as a dependent of the flush
     * bean, so PekkoConfig (and its {@code @PreDestroy}) is destroyed first.
     */
    @Test
    void flushIsARealDependency() throws NoSuchFieldException {
        Field field = PekkoConfig.class.getDeclaredField("telemetryShutdownFlush");
        assertThat(field.isAnnotationPresent(Autowired.class)).isTrue();
        assertThat(field.isAnnotationPresent(Lazy.class)).isFalse();
    }

    private static PekkoConfig pekkoConfig(RecordingCoordinator recordingCoordinator,
                                           DuckLakeWriteChannel writeChannel,
                                           TelemetryShutdownFlush flush) {
        PekkoConfig config = new PekkoConfig();
        ReflectionTestUtils.setField(config, "recordingCoordinator", recordingCoordinator);
        ReflectionTestUtils.setField(config, "writeChannel", writeChannel);
        ReflectionTestUtils.setField(config, "telemetryShutdownFlush", flush);
        return config;
    }
}
