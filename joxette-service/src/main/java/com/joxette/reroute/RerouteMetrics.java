package com.joxette.reroute;

import com.joxette.metrics.JoxetteMetrics;
import com.joxette.reroute.ChunkDiff.Counts;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Re-route meters (spec 11.13, minus the cross-node pause meters of the cluster design): rows by outcome, chunk and
 * apply- and flush-pause timers, conflicts, and the {@code joxette.reroute.active} gauge. Tags are the topic and fixed values only.
 */
@Component
public class RerouteMetrics {

    private final JoxetteMetrics metrics;
    private final AtomicInteger active = new AtomicInteger();

    public RerouteMetrics(JoxetteMetrics metrics) {
        this.metrics = metrics;
        metrics.registerRerouteActiveGauge(active::get);
    }

    ObservationRegistry observations() {
        return metrics.observationRegistry();
    }

    void jobStarted() {
        active.incrementAndGet();
    }

    void jobEnded() {
        active.decrementAndGet();
    }

    /** One applied chunk: its row outcomes and how long it took end to end. */
    void chunk(String topic, Counts n, Duration took) {
        rows(topic, "inserted", n.entityRowsInserted());
        rows(topic, "deleted", n.entityRowsDeleted());
        rows(topic, "updated", n.entityRowsUpdated());
        rows(topic, "general_updated", n.generalRowsUpdated());
        rows(topic, "skipped_erased", n.skippedErased());
        rows(topic, "skipped_expired", n.skippedExpired());
        rows(topic, "skipped_truncated", n.skippedTruncated());
        rows(topic, "kept_unmatched", n.keptUnmatched());
        metrics.rerouteChunk(topic).record(took);
    }

    /** One apply task (the recording pause), whatever its outcome. */
    void pause(String topic, Duration took) {
        metrics.reroutePause(topic, "apply").record(took);
    }

    /** One flush task of the job's tables (a recording pause too), whatever its outcome. */
    void flushPause(String topic, Duration took) {
        metrics.reroutePause(topic, "flush").record(took);
    }

    void conflict(String topic) {
        metrics.rerouteConflicts(topic).increment();
    }

    private void rows(String topic, String outcome, long n) {
        if (n > 0) metrics.rerouteRows(topic, outcome).increment(n);
    }
}
