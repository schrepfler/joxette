package com.joxette.replay;

import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.io.OutputStream;

/**
 * The response of the {@code StreamingResponseBody} running on the current thread,
 * bound by {@code com.joxette.config.StreamingResponseInterceptor} for the duration
 * of the stream.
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

    private static final ThreadLocal<HttpServletResponse> CURRENT = new ThreadLocal<>();

    private StreamingResponseContext() {}

    public static void bind(HttpServletResponse response) {
        CURRENT.set(response);
    }

    public static void unbind() {
        CURRENT.remove();
    }

    /**
     * The servlet output stream of the bound response, whose {@code flush()} reaches
     * the client; {@code fallback} when nothing is bound (e.g. unit tests).
     */
    static OutputStream flushingOutputStream(OutputStream fallback) throws IOException {
        HttpServletResponse response = CURRENT.get();
        return response == null ? fallback : response.getOutputStream();
    }
}
