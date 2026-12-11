package com.joxette.replay;

import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.io.OutputStream;

/**
 * The response and {@link StreamCancellation} of the {@code StreamingResponseBody}
 * running on the current thread, bound by
 * {@code com.joxette.config.StreamingResponseInterceptor} for the duration of the
 * stream. NDJSON streams read both at their start, on the bound thread, before they
 * fork.
 *
 * <p>Spring Framework 7 hands a {@code StreamingResponseBody} a non-flushing wrapper
 * of the servlet output stream (unless {@code spring.http.response.flush.enabled} is
 * set), so {@code flush()} is a no-op and NDJSON lines only leave in 8 KB buffer
 * flushes: live follow lines and heartbeats are held back, and a response completed
 * early ends wherever the buffer happened to end, mid-line. NDJSON streams write to
 * {@link #flushingOutputStream} instead. The bound response is Spring's async
 * lifecycle wrapper, which rejects writes once the request has completed, so a
 * stream that outlives its request cannot touch a recycled response.
 */
public final class StreamingResponseContext {

    private record Bound(HttpServletResponse response, StreamCancellation cancellation) {}

    private static final ThreadLocal<Bound> CURRENT = new ThreadLocal<>();

    private StreamingResponseContext() {}

    public static void bind(HttpServletResponse response, StreamCancellation cancellation) {
        CURRENT.set(new Bound(response, cancellation));
    }

    public static void unbind() {
        CURRENT.remove();
    }

    /**
     * The servlet output stream of the bound response, whose {@code flush()} reaches
     * the client; {@code fallback} when nothing is bound (e.g. unit tests).
     */
    static OutputStream flushingOutputStream(OutputStream fallback) throws IOException {
        Bound bound = CURRENT.get();
        return bound == null || bound.response() == null ? fallback : bound.response().getOutputStream();
    }

    /** The bound stream's cancellation; {@link StreamCancellation#none()} when nothing is bound. */
    static StreamCancellation cancellation() {
        Bound bound = CURRENT.get();
        return bound == null || bound.cancellation() == null ? StreamCancellation.none() : bound.cancellation();
    }
}
