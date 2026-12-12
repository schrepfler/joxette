package com.joxette.timeline;

import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.atomic.LongAdder;

/**
 * Per-request accumulator behind the {@code Server-Timing} header of the timeline reads. Bound as a {@link ScopedValue}
 * for the duration of a service call; {@link StreamQueryExecutor} reads it on the calling thread and adds from its pool
 * threads, hence the adders. An unbound request records nothing.
 *
 * <p>{@code wait}: queued for a pool thread. {@code query}: on-thread time of the statements, row fetch and mapping
 * included. {@code build}: service time left after those two, floored at 0. {@code serialize}: writing the body.
 */
public final class RequestTiming {

    private static final ScopedValue<RequestTiming> CURRENT = ScopedValue.newInstance();

    private final LongAdder waitNs = new LongAdder();
    private final LongAdder queryNs = new LongAdder();
    private volatile long serviceNs;
    private volatile long serializeNs;

    /** The timing bound to the calling thread's scope, or null. */
    static RequestTiming current() {
        return CURRENT.isBound() ? CURRENT.get() : null;
    }

    /** Runs {@code op} with a fresh timing bound; records the elapsed time as the service time. */
    public static <T> T measure(RequestTiming timing, java.util.function.Supplier<T> op) {
        long start = System.nanoTime();
        try {
            return ScopedValue.where(CURRENT, timing).call(op::get);
        } finally {
            timing.serviceNs = System.nanoTime() - start;
        }
    }

    public void addWait(Duration d) { waitNs.add(d.toNanos()); }

    public void addQuery(Duration d) { queryNs.add(d.toNanos()); }

    public void setService(Duration d) { serviceNs = d.toNanos(); }

    public void setSerialize(Duration d) { serializeNs = d.toNanos(); }

    /** {@code wait;dur=1.2, query;dur=3.4, build;dur=0.5, serialize;dur=0.1} (milliseconds, one decimal). */
    public String header() {
        long w = waitNs.sum();
        long q = queryNs.sum();
        long build = Math.max(0, serviceNs - w - q);
        return String.format(Locale.ROOT, "wait;dur=%.1f, query;dur=%.1f, build;dur=%.1f, serialize;dur=%.1f",
                w / 1e6, q / 1e6, build / 1e6, serializeNs / 1e6);
    }
}
