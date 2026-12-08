package com.joxette.index;

import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Spec 5.4: increments {@code joxette.entity.matcher.conflicts} once per (message, entity type) and logs at most one
 * WARN per (entity type, topic) per interval, naming the position, both matchers and ids, and how many were suppressed.
 */
public final class ConflictReporter {

    private static final Logger log = LoggerFactory.getLogger(ConflictReporter.class);

    private static final class Window {
        boolean warned;
        long lastWarn;
        long suppressed;
    }

    private final JoxetteMetrics metrics;
    private final long intervalNanos;
    private final LongSupplier clock;
    private final ConcurrentMap<String, Window> windows = new ConcurrentHashMap<>();
    private final AtomicLong warnings = new AtomicLong();

    public ConflictReporter(JoxetteMetrics metrics, Duration interval) {
        this(metrics, interval, System::nanoTime);
    }

    public ConflictReporter(JoxetteMetrics metrics, Duration interval, LongSupplier nanoClock) {
        this.metrics = metrics;
        this.intervalNanos = interval.toNanos();
        this.clock = nanoClock;
    }

    public void report(KafkaMessage message, List<MessageIndexer.Conflict> conflicts) {
        Set<String> counted = new HashSet<>();
        for (MessageIndexer.Conflict c : conflicts) {
            if (!counted.add(c.entityType())) continue;
            metrics.entityMatcherConflicts(c.entityType(), message.topic()).increment();
            Window w = windows.computeIfAbsent(c.entityType() + '\u0000' + message.topic(), k -> new Window());
            long suppressed;
            synchronized (w) {
                long now = clock.getAsLong();
                if (w.warned && now - w.lastWarn < intervalNanos) {
                    w.suppressed++;
                    continue;
                }
                suppressed = w.suppressed;
                w.warned = true;
                w.lastWarn = now;
                w.suppressed = 0;
            }
            warnings.incrementAndGet();
            log.warn("Entity matcher conflict for '{}' on topic '{}' partition {} offset {}: matcher #{} won with id '{}' "
                            + "but matcher #{} yields '{}' ({} more conflict(s) since the previous warning)",
                    c.entityType(), message.topic(), message.partition(), message.offset(),
                    c.winnerOrdinal(), c.winnerId(), c.ordinal(), c.id(), suppressed);
        }
    }

    /** WARNs logged so far (tests). */
    public long warnings() {
        return warnings.get();
    }
}
