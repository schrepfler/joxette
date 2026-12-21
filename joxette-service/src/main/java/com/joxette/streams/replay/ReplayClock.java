package com.joxette.streams.replay;

import java.time.Duration;
import java.util.concurrent.locks.LockSupport;

/** Time source and sleeper for paced emission; targets are absolute on the {@link #nanoTime()} scale. */
public interface ReplayClock {

    long nanoTime();

    /** Blocks until {@code nanoTime() >= nanos}; returns at once if already passed. */
    void sleepUntil(long nanos) throws InterruptedException;

    /**
     * Wraps {@code base} so a wait never goes more than {@code every} without calling
     * {@code heartbeat}: long sleeps are cut into slices, and a heartbeat is due once {@code every}
     * has passed since the last one (or since the wrap). A heartbeat that throws interrupts the
     * calling thread and ends the sleep with {@link InterruptedException}, which stops
     * {@link ScheduledMerge#emit} like a cancel. The returned clock is not thread-safe (one replay).
     */
    static ReplayClock withHeartbeat(ReplayClock base, Duration every, Runnable heartbeat) {
        long everyNanos = every.toNanos();
        if (everyNanos <= 0) {
            throw new IllegalArgumentException("heartbeat interval must be > 0: " + every);
        }
        return new ReplayClock() {
            private long lastBeat = base.nanoTime();

            @Override
            public long nanoTime() {
                return base.nanoTime();
            }

            @Override
            public void sleepUntil(long nanos) throws InterruptedException {
                while (true) {
                    long now = base.nanoTime();
                    if (now - lastBeat >= everyNanos) {
                        lastBeat = now;
                        try {
                            heartbeat.run();
                        } catch (RuntimeException e) {
                            Thread.currentThread().interrupt();
                            InterruptedException ie = new InterruptedException("heartbeat failed: " + e.getMessage());
                            ie.initCause(e);
                            throw ie;
                        }
                    }
                    if (now - nanos >= 0) {
                        return;
                    }
                    long sliceEnd = lastBeat + everyNanos;
                    base.sleepUntil(sliceEnd - nanos < 0 ? sliceEnd : nanos);
                }
            }
        };
    }

    ReplayClock SYSTEM = new ReplayClock() {
        @Override
        public long nanoTime() {
            return System.nanoTime();
        }

        @Override
        public void sleepUntil(long nanos) throws InterruptedException {
            long remaining;
            while ((remaining = nanos - System.nanoTime()) > 0) {
                LockSupport.parkNanos(remaining);
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
            }
        }
    };
}
