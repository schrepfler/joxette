package com.joxette.telemetry;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.springframework.context.SmartLifecycle;

import java.util.concurrent.TimeUnit;

/**
 * Flushes buffered spans once background tasks (maintenance runs, replays) have stopped,
 * so a run that ends during shutdown still exports. Lower phase = stops later.
 */
public class TelemetryShutdownFlush implements SmartLifecycle {

    private final SdkTracerProvider tracerProvider;
    private volatile boolean running;

    public TelemetryShutdownFlush(SdkTracerProvider tracerProvider) {
        this.tracerProvider = tracerProvider;
    }

    @Override public void start() { running = true; }

    @Override
    public void stop() {
        tracerProvider.forceFlush().join(5, TimeUnit.SECONDS);
        running = false;
    }

    @Override public boolean isRunning() { return running; }

    @Override public int getPhase() { return BackgroundTaskRegistry.PHASE - 1; }
}
