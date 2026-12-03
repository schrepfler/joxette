package com.joxette.telemetry;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TraceParentTest {

    private final Tracer tracer = SdkTracerProvider.builder()
            // a provider without a span processor hands out invalid no-op spans
            .addSpanProcessor(SimpleSpanProcessor.create(InMemorySpanExporter.create()))
            .build().get("test");

    @Test
    void current_isNullWithoutAnActiveSpan() {
        assertThat(TraceParent.current()).isNull();
    }

    @Test
    void roundTrip_attachRestoresTheCallersTraceAsRemoteParent() {
        Span caller = tracer.spanBuilder("http").startSpan();
        String traceparent;
        try (Scope ignored = caller.makeCurrent()) {
            traceparent = TraceParent.current();
        } finally {
            caller.end();
        }
        assertThat(traceparent).startsWith("00-" + caller.getSpanContext().getTraceId() + "-");

        // Different thread / node: nothing current until attach.
        try (Scope ignored = TraceParent.attach(traceparent)) {
            Span child = tracer.spanBuilder("joxette.compaction").startSpan();
            assertThat(child.getSpanContext().getTraceId()).isEqualTo(caller.getSpanContext().getTraceId());
            child.end();
        }
    }

    @Test
    void attach_toleratesNullAndGarbage() {
        try (Scope a = TraceParent.attach(null); Scope b = TraceParent.attach("not-a-traceparent")) {
            assertThat(Span.current().getSpanContext().isValid()).isFalse();
        }
    }
}
