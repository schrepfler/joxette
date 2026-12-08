package com.joxette.index;

import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.KafkaMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class ConflictReporterTest {

    @Test
    void countsOncePerMessageAndType_andWarnsAtMostOncePerInterval() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AtomicLong now = new AtomicLong(0);
        ConflictReporter reporter = new ConflictReporter(new JoxetteMetrics(registry), Duration.ofSeconds(60), now::get);
        KafkaMessage m = new KafkaMessage("feed", 3, 42, 0, null, null, List.of());
        List<MessageIndexer.Conflict> twoForFixture = List.of(
                new MessageIndexer.Conflict("fixture", 0, "1", 1, "2"),
                new MessageIndexer.Conflict("fixture", 0, "1", 2, "3"));

        reporter.report(m, twoForFixture);
        now.addAndGet(Duration.ofSeconds(1).toNanos());
        reporter.report(m, twoForFixture);
        now.addAndGet(Duration.ofSeconds(60).toNanos());
        reporter.report(m, twoForFixture);

        assertThat(registry.get("joxette.entity.matcher.conflicts").tag("entity_type", "fixture").tag("topic", "feed")
                .counter().count()).isEqualTo(3.0);
        assertThat(registry.get("joxette.entity.matcher.conflicts").counter().getId().getTags())
                .extracting(io.micrometer.core.instrument.Tag::getKey).containsExactlyInAnyOrder("entity_type", "topic");
        assertThat(reporter.warnings()).isEqualTo(2);
    }
}
