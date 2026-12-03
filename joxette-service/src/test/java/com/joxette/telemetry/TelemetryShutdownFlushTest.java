package com.joxette.telemetry;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryShutdownFlushTest {

    @Test
    void stop_flushesBufferedSpans() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(exporter).setScheduleDelay(Duration.ofHours(1)).build())
                .build();
        provider.get("test").spanBuilder("joxette.compaction").startSpan().end();
        assertThat(exporter.getFinishedSpanItems()).isEmpty();

        TelemetryShutdownFlush flush = new TelemetryShutdownFlush(provider);
        flush.start();
        flush.stop();

        assertThat(exporter.getFinishedSpanItems()).extracting(s -> s.getName()).containsExactly("joxette.compaction");
        assertThat(flush.isRunning()).isFalse();
    }

    @Test
    void stopsAfterBackgroundTasks() {
        assertThat(new TelemetryShutdownFlush(SdkTracerProvider.builder().build()).getPhase())
                .isLessThan(BackgroundTaskRegistry.PHASE);
    }
}
