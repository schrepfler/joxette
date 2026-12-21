package com.joxette.streams.replay;

import java.util.concurrent.locks.LockSupport;

/** Time source and sleeper for paced emission; targets are absolute on the {@link #nanoTime()} scale. */
public interface ReplayClock {

    long nanoTime();

    /** Blocks until {@code nanoTime() >= nanos}; returns at once if already passed. */
    void sleepUntil(long nanos) throws InterruptedException;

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
