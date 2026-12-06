package com.joxette.telemetry.read;

import java.time.Duration;

/**
 * Runs {@code tick} once immediately, then every {@code period}, until the handle is cancelled.
 * The tick always runs on a thread of the scheduler's own, never inline on the caller:
 * {@link TelemetryLiveHub} relies on this to deliver a new subscriber's replay before any tick.
 */
public interface TickScheduler {

    interface Handle {
        void cancel();
    }

    Handle schedule(String name, Duration period, Runnable tick);
}
