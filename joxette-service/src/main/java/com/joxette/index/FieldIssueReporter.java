package com.joxette.index;

import com.joxette.metrics.JoxetteMetrics;
import io.micrometer.core.instrument.Counter;
import com.joxette.replay.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Spec 10: counts every skipped field value and WARNs on the first invalid/non_scalar per (topic, field) per 10 minutes.
 * Recorders use the one {@link #shared} instance per service, so the WARN limit holds across a topic's per-partition
 * recorders; counters are looked up once per (topic, field, reason).
 */
public final class FieldIssueReporter {

    private static final Logger log = LoggerFactory.getLogger(FieldIssueReporter.class);
    private static final long WARN_INTERVAL_NANOS = Duration.ofMinutes(10).toNanos();

    private final JoxetteMetrics metrics;
    private final LongSupplier clock;
    private final ConcurrentMap<String, Long> lastWarn = new ConcurrentHashMap<>();
    private final AtomicLong warnings = new AtomicLong();
    private final ConcurrentMap<String, Counter> counters = new ConcurrentHashMap<>();

    /** The service-wide reporter of {@code metrics}. */
    public static FieldIssueReporter shared(JoxetteMetrics metrics) {
        return metrics.shared(FieldIssueReporter.class, () -> new FieldIssueReporter(metrics));
    }

    public FieldIssueReporter(JoxetteMetrics metrics) {
        this(metrics, System::nanoTime);
    }

    public FieldIssueReporter(JoxetteMetrics metrics, LongSupplier nanoClock) {
        this.metrics = metrics;
        this.clock = nanoClock;
    }

    public void report(KafkaMessage message, IndexedMetadata metadata) {
        if (metadata == null || metadata.issues().isEmpty()) return;
        metadata.issues().forEach((field, issue) -> {
            counter(message.topic(), field, issue.tag()).increment();
            if (issue == FieldIssue.INVALID || issue == FieldIssue.NON_SCALAR) warn(message, field, issue);
        });
    }

    private Counter counter(String topic, String field, String reason) {
        return counters.computeIfAbsent(topic + '\u0000' + field + '\u0000' + reason,
                k -> metrics.indexFieldIssues(topic, field, reason));
    }

    private void warn(KafkaMessage message, String field, FieldIssue issue) {
        String key = message.topic() + '\u0000' + field;
        long now = clock.getAsLong();
        boolean[] due = {false};
        lastWarn.compute(key, (k, last) -> {
            if (last == null || now - last >= WARN_INTERVAL_NANOS) {
                due[0] = true;
                return now;
            }
            return last;
        });
        if (!due[0]) return;
        warnings.incrementAndGet();
        log.warn("Indexed field '{}' on topic '{}' is {} at partition {} offset {}: stored NULL and listed in skipped "
                + "(at most one warning per field per 10 minutes)", field, message.topic(), issue.tag(),
                message.partition(), message.offset());
    }

    public long warnings() {
        return warnings.get();
    }
}
