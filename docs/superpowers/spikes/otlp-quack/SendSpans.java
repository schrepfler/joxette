///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS io.opentelemetry:opentelemetry-sdk:1.68.0
//DEPS io.opentelemetry:opentelemetry-exporter-otlp:1.68.0
//JAVA 25

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Spike: sends a two-span trace and one counter. arg0 = http|grpc (default http). */
public class SendSpans {
    public static void main(String[] args) throws Exception {
        boolean grpc = args.length > 0 && args[0].equals("grpc");
        Resource resource = Resource.getDefault().merge(Resource.create(Attributes.of(
                AttributeKey.stringKey("service.name"), "joxette",
                AttributeKey.stringKey("service.instance.id"), "spike-host:1")));
        SpanExporter exporter = grpc
                ? OtlpGrpcSpanExporter.builder().setEndpoint("http://localhost:4317").build()
                : OtlpHttpSpanExporter.builder().setEndpoint("http://localhost:4318/v1/traces").build();
        SdkTracerProvider tp = SdkTracerProvider.builder().setResource(resource)
                .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        SdkMeterProvider mp = SdkMeterProvider.builder().setResource(resource)
                .registerMetricReader(PeriodicMetricReader.builder(
                        OtlpHttpMetricExporter.builder().setEndpoint("http://localhost:4318/v1/metrics").build())
                        .setInterval(Duration.ofSeconds(1)).build())
                .build();

        Tracer tracer = tp.get("spike");
        Span root = tracer.spanBuilder("joxette.compaction")
                .setAttribute("joxette.maintenance", "true")
                .setAttribute("files_processed", 120L).startSpan();
        try (Scope ignored = root.makeCurrent()) {
            tracer.spanBuilder("joxette.write").setAttribute("rows", 10L).startSpan().end();
        }
        root.end();
        mp.get("spike").counterBuilder("joxette.spike.count").build().add(5);

        System.out.println("trace_id=" + root.getSpanContext().getTraceId());
        tp.forceFlush().join(10, TimeUnit.SECONDS);
        mp.forceFlush().join(10, TimeUnit.SECONDS);
        tp.shutdown().join(10, TimeUnit.SECONDS);
        mp.shutdown().join(10, TimeUnit.SECONDS);
    }
}
