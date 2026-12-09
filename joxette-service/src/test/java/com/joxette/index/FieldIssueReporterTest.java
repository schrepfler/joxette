package com.joxette.index;

import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.KafkaMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class FieldIssueReporterTest {

    @Test
    void countsEveryIssue_andWarnsOnInvalidOrNonScalarAtMostOncePer10Minutes() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AtomicLong now = new AtomicLong();
        FieldIssueReporter reporter = new FieldIssueReporter(new JoxetteMetrics(registry), now::get);
        TopicIndexPlan plan = TopicIndexPlan.build("feed", List.of(), List.of(
                new IndexedFieldConfig("a", com.joxette.management.IdSource.VALUE, "$.a", IndexedFieldType.LONG),
                new IndexedFieldConfig("b", com.joxette.management.IdSource.VALUE, "$.b", IndexedFieldType.LONG)));
        IndexedMetadata md = IndexedMetadata.of(plan, Map.of(), Map.of("b", 5L),
                Map.of("a", FieldIssue.INVALID, "b", FieldIssue.COERCED));
        KafkaMessage m = new KafkaMessage("feed", 0, 1, 0, null, null, List.of());

        reporter.report(m, md);
        reporter.report(m, md);
        now.addAndGet(Duration.ofMinutes(10).toNanos());
        reporter.report(m, md);

        assertThat(registry.get("joxette.index.field.issues").tag("field", "a").tag("reason", "invalid").counter().count()).isEqualTo(3.0);
        assertThat(registry.get("joxette.index.field.issues").tag("field", "b").tag("reason", "coerced").counter().count()).isEqualTo(3.0);
        assertThat(reporter.warnings()).isEqualTo(2);
    }

    /** Per-partition recorders share one reporter per service, so the WARN limit is per (topic, field) service-wide. */
    @Test
    void shared_isOneInstancePerMetrics_andRateLimitsAcrossCallers() {
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
        FieldIssueReporter first = FieldIssueReporter.shared(metrics);

        assertThat(FieldIssueReporter.shared(metrics)).isSameAs(first);
        assertThat(FieldIssueReporter.shared(new JoxetteMetrics(new SimpleMeterRegistry()))).isNotSameAs(first);

        TopicIndexPlan plan = TopicIndexPlan.build("feed", List.of(), List.of(
                new IndexedFieldConfig("a", com.joxette.management.IdSource.VALUE, "$.a", IndexedFieldType.LONG)));
        IndexedMetadata md = IndexedMetadata.of(plan, Map.of(), Map.of(), Map.of("a", FieldIssue.INVALID));
        FieldIssueReporter.shared(metrics).report(new KafkaMessage("feed", 0, 1, 0, null, null, List.of()), md);
        FieldIssueReporter.shared(metrics).report(new KafkaMessage("feed", 1, 1, 0, null, null, List.of()), md);
        assertThat(first.warnings()).isEqualTo(1);
    }

    /** No Counter.builder().register() on the hot path: one meter lookup per (topic, field, reason). */
    @Test
    void countersAreCached() {
        AtomicInteger lookups = new AtomicInteger();
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry()) {
            @Override
            public io.micrometer.core.instrument.Counter indexFieldIssues(String topic, String field, String reason) {
                lookups.incrementAndGet();
                return super.indexFieldIssues(topic, field, reason);
            }
        };
        FieldIssueReporter reporter = new FieldIssueReporter(metrics);
        TopicIndexPlan plan = TopicIndexPlan.build("feed", List.of(), List.of(
                new IndexedFieldConfig("a", com.joxette.management.IdSource.VALUE, "$.a", IndexedFieldType.LONG)));
        IndexedMetadata md = IndexedMetadata.of(plan, Map.of(), Map.of(), Map.of("a", FieldIssue.COERCED));
        KafkaMessage m = new KafkaMessage("feed", 0, 1, 0, null, null, List.of());

        for (int i = 0; i < 5; i++) reporter.report(m, md);

        assertThat(lookups.get()).isEqualTo(1);
    }
}
