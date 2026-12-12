package com.joxette.index;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Readers' cache of the stamp registry, the current indexed fields and which cassette tables have a VARIANT metadata
 * column (spec 7.3). Refreshed every 30 s and after a local router reload; a failed load keeps the last snapshot. A stamp
 * written moments ago by another node may be missing: readers treat unknown stamps as incompatible, which is safe.
 * {@link #current()} never throws: a failed load is logged and the previous snapshot (initially {@link Snapshot#EMPTY})
 * stays in use.
 */
public final class StampRegistry {

    private static final Logger log = LoggerFactory.getLogger(StampRegistry.class);

    public static final Duration DEFAULT_TTL = Duration.ofSeconds(30);

    /**
     * @param byStamp       stamp → its canonical config
     * @param stampsByTopic topic → its stamps, newest first
     * @param currentFields topic → today's indexed fields
     * @param variantTables cassette table names (no schema) whose metadata column is VARIANT
     * @param ixStampTables cassette table names (no schema) whose columns include the flat
     *                      {@code ix_stamp}
     * @param matcherNames  matcher id → its current name (label), from {@code entity_source_matchers}: labels aren't hashed
     *                      (spec 7.1), so they come from the config table, refreshed with the registry (a matcher write
     *                      reloads the router, whose reload listener invalidates the registry). Unnamed and deleted
     *                      matchers are absent.
     */
    public record Snapshot(Map<String, TopicIndexPlan.CanonicalConfig> byStamp, Map<String, List<String>> stampsByTopic,
                           Map<String, List<IndexedFieldConfig>> currentFields, Set<String> variantTables,
                           Map<Long, String> matcherNames, Set<String> ixStampTables) {
        public static final Snapshot EMPTY = new Snapshot(Map.of(), Map.of(), Map.of(), Set.of(), Map.of(), Set.of());

        public Snapshot {
            byStamp = Map.copyOf(byStamp);
            stampsByTopic = Map.copyOf(stampsByTopic);
            currentFields = Map.copyOf(currentFields);
            variantTables = Set.copyOf(variantTables);
            matcherNames = Map.copyOf(matcherNames);
            ixStampTables = Set.copyOf(ixStampTables);
        }

        /** Without {@code ixStampTables}. */
        public Snapshot(Map<String, TopicIndexPlan.CanonicalConfig> byStamp, Map<String, List<String>> stampsByTopic,
                        Map<String, List<IndexedFieldConfig>> currentFields, Set<String> variantTables,
                        Map<Long, String> matcherNames) {
            this(byStamp, stampsByTopic, currentFields, variantTables, matcherNames, Set.of());
        }

        /** Without matcher names. */
        public Snapshot(Map<String, TopicIndexPlan.CanonicalConfig> byStamp, Map<String, List<String>> stampsByTopic,
                        Map<String, List<IndexedFieldConfig>> currentFields, Set<String> variantTables) {
            this(byStamp, stampsByTopic, currentFields, variantTables, Map.of());
        }
    }

    @FunctionalInterface
    public interface Loader {
        Snapshot load();
    }

    private final Loader loader;
    private final long ttlNanos;
    private final LongSupplier clock;
    private volatile Snapshot snapshot = Snapshot.EMPTY;
    private volatile long loadedAt;
    private volatile boolean stale = true;
    private final ReentrantLock refreshing = new ReentrantLock();
    private final AtomicLong generation = new AtomicLong();

    public StampRegistry(Loader loader) {
        this(loader, DEFAULT_TTL, System::nanoTime);
    }

    public StampRegistry(Loader loader, Duration ttl, LongSupplier nanoClock) {
        this.loader = loader;
        this.ttlNanos = ttl.toNanos();
        this.clock = nanoClock;
    }

    public Snapshot current() {
        if (due()) refresh();
        return snapshot;
    }

    /** The next {@link #current()} reloads (called after a local router reload). */
    public void invalidate() {
        stale = true;
        generation.incrementAndGet();
    }

    /**
     * Moves on every {@link #invalidate()} and every successful load (a failed load keeps the snapshot and the
     * generation). A cheap volatile read that never loads: long-lived readers (follow sessions) compare it to decide when
     * to re-resolve what they derived from {@link #current()}.
     */
    public long generation() {
        return generation.get();
    }

    private boolean due() {
        return stale || clock.getAsLong() - loadedAt >= ttlNanos;
    }

    /**
     * One loader at a time; a caller that finds a load in progress doesn't wait for it but serves the previous snapshot
     * (EMPTY before the first load completes, so readers fall back), keeping a slow catalog off request latency.
     */
    private void refresh() {
        if (!refreshing.tryLock()) return;
        try {
            if (!due()) return;
            // cleared before loading: an invalidate() during the load triggers another load afterwards
            stale = false;
            try {
                snapshot = loader.load();
                generation.incrementAndGet();
            } catch (RuntimeException e) {
                log.warn("Metadata index stamp registry load failed ({}); keeping the previous snapshot", e.getMessage());
            }
            loadedAt = clock.getAsLong();
        } finally {
            refreshing.unlock();
        }
    }
}
