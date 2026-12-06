package com.joxette.telemetry.read;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/** One virtual thread per schedule, tracked by {@link BackgroundTaskRegistry} for shutdown. */
public final class VirtualThreadTickScheduler implements TickScheduler {

    private static final Logger log = LoggerFactory.getLogger(VirtualThreadTickScheduler.class);
    private final BackgroundTaskRegistry registry;

    public VirtualThreadTickScheduler(BackgroundTaskRegistry registry) {
        this.registry = registry;
    }

    @Override
    public Handle schedule(String name, Duration period, Runnable tick) {
        BackgroundTaskRegistry.TaskHandle handle = registry.submit(name, () -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    tick.run();
                } catch (RuntimeException e) {
                    log.warn("Tick '{}' failed: {}", name, e.toString());
                }
                try {
                    Thread.sleep(period);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
        return handle::cancel;
    }
}
