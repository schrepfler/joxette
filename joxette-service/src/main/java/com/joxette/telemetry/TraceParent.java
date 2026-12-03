package com.joxette.telemetry;

import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Carries trace context across Pekko messages as a W3C {@code traceparent} string.
 * Messages may cross nodes (cluster singleton), so they must not hold a live
 * Observation/Span. The Micrometer-to-OTel bridge keeps OTel's {@link Context#current()}
 * in sync with open Observation scopes, and {@code OtelTracer.nextSpan()} parents new
 * spans on {@link Context#current()}, so attaching here is enough for the next
 * Observation started on this thread to become a child of the sender's span.
 */
public final class TraceParent {

    private static final String HEADER = "traceparent";

    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override public Iterable<String> keys(Map<String, String> carrier) { return List.of(HEADER); }
        @Override public String get(Map<String, String> carrier, String key) { return carrier == null ? null : carrier.get(key); }
    };

    private TraceParent() {}

    /** The current context's {@code traceparent}, or {@code null} when nothing is being traced. */
    public static String current() {
        Map<String, String> carrier = new HashMap<>(2);
        W3CTraceContextPropagator.getInstance().inject(Context.current(), carrier, Map::put);
        return carrier.get(HEADER);
    }

    /**
     * Makes {@code traceparent} the current remote parent until the scope closes.
     * Null or malformed input yields a scope with no parent (the propagator ignores it).
     */
    public static Scope attach(String traceparent) {
        if (traceparent == null || traceparent.isBlank()) {
            return Scope.noop();
        }
        return W3CTraceContextPropagator.getInstance()
                .extract(Context.root(), Map.of(HEADER, traceparent), GETTER)
                .makeCurrent();
    }
}
