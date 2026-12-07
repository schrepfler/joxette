package com.joxette.compaction;

import com.joxette.compaction.CassetteCatalogStats.TableStats;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.TopicConfig;
import com.joxette.metrics.JoxetteMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * File-count-triggered compaction. Every {@code joxette.compaction.threshold.check-interval}
 * (default 5 min) this reads each cassette table's live data files and inlined rows from the
 * DuckLake catalog ({@link CassetteCatalogStats}, metadata only) and:
 * <ul>
 *   <li>publishes {@code joxette.cassette.data.files} per table (tags: {@code table_type} plus
 *       {@code entity_type} or {@code topic});</li>
 *   <li>asks for a {@link TriggerSource#THRESHOLD} compaction run over every table whose files
 *       exceed {@code compaction.entity.max-files} / {@code compaction.general.max-files}, or
 *       whose inlined rows exceed {@code compaction.threshold.inlined-flush-rows}.</li>
 * </ul>
 *
 * <p>A catch-up burst that writes hundreds of thousands of small files is therefore merged
 * within minutes instead of waiting a day for the cron run, whose {@code lookback-days} skips
 * fresh files. The run goes through the compaction singleton (see
 * {@link SingletonThresholdCompactionTrigger}); if any run is already in progress (cron, manual
 * or a previous threshold run) the singleton says busy and the next tick tries again.
 *
 * <p>Catalog reads run on {@code healthDuckDbConnection} — a {@code duplicate()} of the shared
 * connection used for catalog metrics — never on the shared connection itself. The topic list
 * (to map {@code general_*} tables back to topic names) comes from {@link ConfigRepository}.
 */
@Component
@ConditionalOnProperty(name = "joxette.compaction.enabled", matchIfMissing = true)
public class CassetteFileCountMonitor {

    private static final Logger log = LoggerFactory.getLogger(CassetteFileCountMonitor.class);

    private final Connection conn;
    private final JoxetteProperties props;
    private final ConfigRepository configRepo;
    private final JoxetteMetrics metrics;
    private final ThresholdCompactionTrigger trigger;

    /** Gauge state per table name; held strongly here (and in JoxetteMetrics). */
    private final Map<String, AtomicLong> fileGauges = new ConcurrentHashMap<>();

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

    @Scheduled(fixedDelayString = "${joxette.compaction.threshold.check-interval:PT5M}",
               initialDelayString = "${joxette.compaction.threshold.check-interval:PT5M}")
    public void scheduledCheck() {
        try {
            check();
        } catch (RuntimeException e) {
            log.warn("Cassette file-count check failed: {}", e.getMessage());
        }
    }

    /**
     * One check: refresh gauges, then trigger a threshold run if any table is over a limit.
     *
     * @return the targets a run was requested for (empty when nothing was over a threshold,
     *         the monitor is disabled, or the catalog couldn't be read)
     */
    public List<String> check() {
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
        List<String> reasons = new ArrayList<>();
        long entityMax = props.getCompaction().getEntity().getMaxFiles();
        long generalMax = props.getCompaction().getGeneral().getMaxFiles();
        long inlinedMax = threshold.getInlinedFlushRows();
        stats.forEach((table, s) -> {
            boolean entity = table.startsWith("entity_");
            long maxFiles = entity ? entityMax : generalMax;
            boolean tooManyFiles = maxFiles > 0 && s.dataFiles() > maxFiles;
            boolean tooManyInlined = inlinedMax > 0 && s.inlinedRows() > inlinedMax;
            if (!tooManyFiles && !tooManyInlined) return;
            String target = targetFor(table, topicsByTable);
            if (target == null) {
                log.debug("Cassette table {} is over a compaction threshold but has no configured topic; skipping", table);
                return;
            }
            targets.add(target);
            reasons.add(table + "(files=" + s.dataFiles() + ", inlined_rows=" + s.inlinedRows() + ")");
        });
        if (targets.isEmpty()) return List.of();

        ThresholdCompactionTrigger.Outcome outcome = trigger.trigger(targets);
        if (outcome == ThresholdCompactionTrigger.Outcome.ACCEPTED) {
            log.info("Threshold compaction requested for {} (entity max-files={}, general max-files={}, "
                    + "inlined-flush-rows={})", reasons, entityMax, generalMax, inlinedMax);
            return targets;
        }
        log.info("Threshold compaction wanted for {} but a compaction run is in progress; retrying next check",
                reasons);
        return List.of();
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
