package com.joxette.index;

import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.KafkaMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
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
}
