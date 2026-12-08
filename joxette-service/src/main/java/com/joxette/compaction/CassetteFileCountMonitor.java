package com.joxette.compaction;

import com.joxette.compaction.CassetteCatalogStats.TableStats;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.TopicConfig;
import com.joxette.metrics.JoxetteMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import com.joxette.config.ConditionalOnCompactionRole;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * File-count-triggered compaction. Every {@code joxette.compaction.threshold.check-interval}
 * (default 5 min) this reads each cassette table's live data files and inlined rows from the
 * DuckLake catalog ({@link CassetteCatalogStats}, metadata only) and:
 * <ul>
 *   <li>publishes {@code joxette.cassette.data.files} per table (tags: {@code table_type} plus
 *       {@code entity_type} or {@code topic});</li>
 *   <li>asks for a {@link TriggerSource#THRESHOLD} run: tables over
 *       {@code compaction.entity.max-files} / {@code compaction.general.max-files} are flushed and
 *       merged (target {@code fixture}, {@code general:<topic>}); tables only over
 *       {@code compaction.threshold.inlined-flush-rows} are just flushed
 *       ({@value CompactionService#FLUSH_ONLY_PREFIX} prefix).</li>
 * </ul>
 *
 * <h2>Back-off</h2>
 * A merge is requested at N files. While the table's count stays at or above N, it is not merged
 * again until it reaches N + {@code threshold.retrigger-growth-files}; a table that more partitions,
 * held locks or failing batches keep over the limit therefore can't re-trigger a full sweep every
 * check and starve the cron and retention. A count below N (progress) clears that.
 *
 * <p>The run goes through the compaction singleton ({@link SingletonThresholdCompactionTrigger});
 * if any run is already in progress it answers busy and the next check tries again.
 *
 * <p>Checks run on the monitor's own thread, never on the shared {@code compactionTaskScheduler},
 * so a slow catalog read or singleton ask can't delay retention or reconciliation. Catalog reads use
 * {@code healthDuckDbConnection} (a {@code duplicate()} of the shared connection), never the shared
 * connection itself.
 *
 * <p>Registered only on nodes with the {@code compaction} role and with
 * {@code joxette.compaction.enabled} not {@code false}.
 */
@Component
@ConditionalOnProperty(name = "joxette.compaction.enabled", matchIfMissing = true)
@ConditionalOnCompactionRole
public class CassetteFileCountMonitor {

    private static final Logger log = LoggerFactory.getLogger(CassetteFileCountMonitor.class);

    private final Connection conn;
    private final JoxetteProperties props;
    private final ConfigRepository configRepo;
    private final JoxetteMetrics metrics;
    private final ThresholdCompactionTrigger trigger;

    /** Gauge state per table name; held strongly here (and in JoxetteMetrics). */
    private final Map<String, AtomicLong> fileGauges = new ConcurrentHashMap<>();
    /** File count at the last accepted merge request, per table (back-off baseline). */
    private final Map<String, Long> mergeRequestedAt = new HashMap<>();
    /** Tables currently held back, so the back-off is logged once per episode. */
    private final Set<String> backedOff = new HashSet<>();

    private ScheduledExecutorService executor;

    public CassetteFileCountMonitor(@Qualifier("healthDuckDbConnection") Connection conn,
                                    JoxetteProperties props,
                                    ConfigRepository configRepo,
                                    JoxetteMetrics metrics,
                                    ThresholdCompactionTrigger trigger) {
        this.conn = conn;
        this.props = props;
        this.configRepo = configRepo;
        this.metrics = metrics;
        this.trigger = trigger;
    }

    @PostConstruct
    void start() {
        Duration interval = props.getCompaction().getThreshold().getCheckInterval();
        if (interval == null || interval.isZero() || interval.isNegative()) {
            log.warn("compaction.threshold.check-interval must be positive (was {}); file-count monitor off", interval);
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "joxette-file-count-monitor");
            t.setDaemon(true);
            return t;
        });
        executor.scheduleWithFixedDelay(this::scheduledCheck, interval.toMillis(), interval.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stop() {
        if (executor != null) executor.shutdownNow();
    }

    void scheduledCheck() {
        try {
            check();
        } catch (RuntimeException e) {
            log.warn("Cassette file-count check failed: {}", e.getMessage());
        }
    }

    /**
     * One check: refresh gauges, then trigger a threshold run if any table is over a limit.
     *
     * @return the targets a run was requested for (empty when nothing was over a threshold, the
     *         monitor is disabled, the catalog couldn't be read, or the singleton was busy)
     */
    public synchronized List<String> check() {
        var threshold = props.getCompaction().getThreshold();
        if (!threshold.isEnabled()) return List.of();

        Map<String, TableStats> stats;
        synchronized (conn) {
            stats = CassetteCatalogStats.read(conn);
        }
        if (stats.isEmpty()) return List.of();

        Map<String, String> topicsByTable = generalTopicsByTable();
        updateGauges(stats, topicsByTable);

        List<String> targets = new ArrayList<>();
        Map<String, Long> mergeCounts = new HashMap<>();
        List<String> reasons = new ArrayList<>();
        long entityMax = props.getCompaction().getEntity().getMaxFiles();
        long generalMax = props.getCompaction().getGeneral().getMaxFiles();
        long inlinedMax = threshold.getInlinedFlushRows();
        long growth = threshold.getRetriggerGrowthFiles();
        stats.forEach((table, s) -> {
            long maxFiles = table.startsWith("entity_") ? entityMax : generalMax;
            boolean overFiles = maxFiles > 0 && s.dataFiles() > maxFiles;
            boolean overInlined = inlinedMax > 0 && s.inlinedRows() > inlinedMax;
            if (!overFiles) {
                mergeRequestedAt.remove(table);
                backedOff.remove(table);
            }
            boolean merge = overFiles && !backOff(table, s.dataFiles(), growth);
            if (!merge && !overInlined) return;
            String target = targetFor(table, topicsByTable);
            if (target == null) {
                log.debug("Cassette table {} is over a compaction threshold but has no configured topic; skipping", table);
                return;
            }
            if (merge) {
                targets.add(target);
                mergeCounts.put(table, s.dataFiles());
            } else {
                targets.add(CompactionService.FLUSH_ONLY_PREFIX + target);
            }
            reasons.add(table + "(files=" + s.dataFiles() + ", inlined_rows=" + s.inlinedRows()
                    + (merge ? ", merge" : ", flush only") + ")");
        });
        if (targets.isEmpty()) return List.of();

        ThresholdCompactionTrigger.Outcome outcome = trigger.trigger(targets);
        if (outcome == ThresholdCompactionTrigger.Outcome.ACCEPTED) {
            mergeRequestedAt.putAll(mergeCounts);
            log.info("Threshold compaction requested for {} (entity max-files={}, general max-files={}, "
                    + "inlined-flush-rows={})", reasons, entityMax, generalMax, inlinedMax);
            return targets;
        }
        log.info("Threshold compaction wanted for {} but a compaction run is in progress; retrying next check",
                reasons);
        return List.of();
    }

    /** True when {@code table} was already merged at a count it hasn't come back below, and hasn't grown enough since. */
    private boolean backOff(String table, long files, long growth) {
        Long requestedAt = mergeRequestedAt.get(table);
        if (requestedAt == null || files < requestedAt) {
            // First time over the limit, or the last merge made progress.
            mergeRequestedAt.remove(table);
            backedOff.remove(table);
            return false;
        }
        if (files >= requestedAt + growth) {
            backedOff.remove(table);
            return false;
        }
        if (backedOff.add(table)) {
            log.info("Cassette table {} is still at {} live data files after a threshold merge requested at {}; "
                    + "not merging it again until it reaches {} (compaction.threshold.retrigger-growth-files) "
                    + "or the cron run", table, files, requestedAt, requestedAt + growth);
        }
        return true;
    }

    private void updateGauges(Map<String, TableStats> stats, Map<String, String> topicsByTable) {
        stats.forEach((table, s) -> {
            AtomicLong holder = fileGauges.computeIfAbsent(table, t -> {
                AtomicLong h = new AtomicLong();
                if (t.startsWith("entity_")) {
                    metrics.registerCassetteDataFilesGauge("entity", "entity_type", t.substring("entity_".length()), h);
                } else {
                    String topic = topicsByTable.getOrDefault(t, t.substring("general_".length()));
                    metrics.registerCassetteDataFilesGauge("general", "topic", topic, h);
                }
                return h;
            });
            holder.set(s.dataFiles());
        });
    }

    private static String targetFor(String table, Map<String, String> topicsByTable) {
        if (table.startsWith("entity_")) return table.substring("entity_".length());
        String topic = topicsByTable.get(table);
        return topic == null ? null : CompactionService.GENERAL_TARGET_PREFIX + topic;
    }

    /** {@code general_<normalized topic>} → topic name, for every topic that writes a general table. */
    private Map<String, String> generalTopicsByTable() {
        Map<String, String> out = new HashMap<>();
        try {
            for (TopicConfig tc : configRepo.listTopics()) {
                if (tc.mode() != null && tc.mode().writesGeneral()) {
                    out.put("general_" + tc.topic().toLowerCase().replaceAll("[^a-z0-9_]", "_"), tc.topic());
                }
            }
        } catch (SQLException e) {
            log.debug("Could not list topics for the file-count monitor: {}", e.getMessage());
        }
        return out;
    }
}
