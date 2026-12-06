package com.joxette.telemetry.read;

import java.time.Duration;

/** Runs {@code tick} once immediately, then every {@code period}, until the handle is cancelled. */
public interface TickScheduler {

    interface Handle {
        void cancel();
    }

    Handle schedule(String name, Duration period, Runnable tick);
}
