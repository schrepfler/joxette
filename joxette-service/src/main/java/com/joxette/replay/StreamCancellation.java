package com.joxette.replay;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Why an NDJSON stream must stop early, shared between the stream and the async
 * request lifecycle ({@code com.joxette.config.StreamingResponseInterceptor}).
 *
 * <p>A flag rather than the thread interrupt Spring sends on timeout: Spring's async
 * response wrapper guards every write and flush with a lock acquired via
 * {@code tryLock(…)} and swallows its {@code InterruptedException}, so an interrupt
 * that arrives while a line is being serialised or written is cleared by the next
 * write and lost. The stream checks this object before every record and heartbeat.
 */
public final class StreamCancellation {

    public enum Reason {
        /** {@code joxette.replay.stream-timeout} elapsed. */
        TIMEOUT,
        /** The container reported an error on the async request (client gone, I/O failure). */
        CONTAINER_ERROR
    }

    private static final StreamCancellation NONE = new StreamCancellation(0L, 0L);

    private final AtomicReference<Reason> reason = new AtomicReference<>();
    private final long timeoutMillis;
    private final long startNanos;

    private StreamCancellation(long timeoutMillis, long startNanos) {
        this.timeoutMillis = timeoutMillis;
        this.startNanos = startNanos;
    }

    /** Starts the clock of a stream with the given timeout (≤ 0 = none). */
    public static StreamCancellation start(long timeoutMillis) {
        return new StreamCancellation(Math.max(0L, timeoutMillis), System.nanoTime());
    }

    /** Never cancelled: streams that run outside an async request (e.g. unit tests). */
    public static StreamCancellation none() {
        return NONE;
    }

    /** Records the first reason; later ones are ignored. No-op on {@link #none()}. */
    public void cancel(Reason why) {
        if (this != NONE) {
            reason.compareAndSet(null, why);
        }
    }

    public long timeoutMillis() {
        return timeoutMillis;
    }

    /**
     * True once the timeout has fired or its deadline has passed. The deadline check
     * lets the stream stop itself on time: the container only checks async timeouts
     * about once a second, and its interrupt reaches the stream before
     * {@link Reason#TIMEOUT} is recorded.
     */
    public boolean timedOut() {
        return reason.get() == Reason.TIMEOUT
                || (timeoutMillis > 0 && System.nanoTime() - startNanos >= timeoutMillis * 1_000_000L);
    }

    /** True once the container's timeout fired ({@link Reason#TIMEOUT} recorded). */
    public boolean timeoutFired() {
        return reason.get() == Reason.TIMEOUT;
    }

    public boolean containerError() {
        return reason.get() == Reason.CONTAINER_ERROR;
    }
}
