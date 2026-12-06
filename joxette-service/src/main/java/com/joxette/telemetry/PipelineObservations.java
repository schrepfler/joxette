package com.joxette.telemetry;

import com.joxette.db.SchemaManager;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.StreamSupport;

/**
 * Names, keys and factories for the recording-pipeline observations. One trace per
 * coalesced batch: {@code joxette.batch} (root) → {@code joxette.route} → {@code joxette.write}
 * (on the drain VT, parented explicitly via {@code WriteBatch.parent()}).
 */
public final class PipelineObservations {

    public static final String BATCH = "joxette.batch";
    public static final String ROUTE = "joxette.route";
    public static final String WRITE = "joxette.write";
    public static final String TOPIC = "topic";
    public static final String OUTCOME = "outcome";
    public static final String COMPLETED = "completed";
    public static final String FAILED = "failed";
    public static final int MAX_LINKS = 32;
    /** Span-only attribute on {@code joxette.write}: sorted, comma-joined lake tables written. */
    public static final String TABLES = "tables";

    private static final TextMapGetter<Headers> KAFKA_HEADERS = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Headers carrier) {
            return StreamSupport.stream(carrier.spliterator(), false).map(Header::key).toList();
        }

        @Override
        public String get(Headers carrier, String key) {
            if (carrier == null) return null;
            Header h = carrier.lastHeader(key);
            return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
        }
    };

    private PipelineObservations() {}

    public static Observation batch(ObservationRegistry registry, String topic,
                                    List<ConsumerRecord<String, byte[]>> records) {
        long partitions = records.stream().mapToInt(ConsumerRecord::partition).distinct().count();
        return Observation.createNotStarted(BATCH, registry)
                .contextualName(BATCH)
                .lowCardinalityKeyValue(TOPIC, topic)
                .highCardinalityKeyValue("records", Integer.toString(records.size()))
                .highCardinalityKeyValue("partitions", Long.toString(partitions));
    }

    public static Observation route(ObservationRegistry registry, String topic) {
        return Observation.createNotStarted(ROUTE, registry)
                .contextualName(ROUTE)
                .lowCardinalityKeyValue(TOPIC, topic);
    }

    public static Observation write(ObservationRegistry registry, String topic, Observation parent) {
        Observation obs = Observation.createNotStarted(WRITE, registry)
                .contextualName(WRITE)
                .lowCardinalityKeyValue(TOPIC, topic);
        if (parent != null) {
            obs.parentObservation(parent);
        }
        return obs;
    }

    /**
     * Lake tables a write batch touches: {@code general_<normalized topic>} when it has general
     * records, plus {@code entity_<type>} per routed entity type. Sorted, distinct, comma-joined.
     */
    public static String tables(String topic, boolean general, Collection<String> entityTypes) {
        TreeSet<String> tables = new TreeSet<>();
        if (general) tables.add("general_" + SchemaManager.normalize(topic));
        for (String type : entityTypes) {
            if (type != null && !type.isBlank()) tables.add("entity_" + type);
        }
        return String.join(",", tables);
    }

    /** Valid W3C {@code traceparent} contexts from the records' headers, first {@value #MAX_LINKS} only. */
    public static List<SpanContext> producerContexts(List<ConsumerRecord<String, byte[]>> records) {
        W3CTraceContextPropagator propagator = W3CTraceContextPropagator.getInstance();
        List<SpanContext> out = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> r : records) {
            if (out.size() >= MAX_LINKS) break;
            if (r.headers() == null || r.headers().lastHeader("traceparent") == null) continue;
            SpanContext ctx = Span.fromContext(propagator.extract(Context.root(), r.headers(), KAFKA_HEADERS))
                    .getSpanContext();
            if (ctx.isValid()) out.add(ctx);
        }
        return out;
    }

    /**
     * Adds producer contexts as links on the current OTel span (the open {@code joxette.batch}
     * span when called inside its scope). No-op when there's no valid current span.
     */
    public static int linkProducers(List<ConsumerRecord<String, byte[]>> records) {
        Span current = Span.current();
        if (!current.getSpanContext().isValid()) return 0;
        List<SpanContext> contexts = producerContexts(records);
        contexts.forEach(current::addLink);
        return contexts.size();
    }
}
