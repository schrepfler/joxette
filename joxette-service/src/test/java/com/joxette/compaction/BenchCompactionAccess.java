package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;

import java.time.Duration;

/**
 * Test-side access for the index read-cost benchmark ({@code com.joxette.bench.lake}) to the production merge statement,
 * {@link CompactionService#mergeSql}, with the production default target file size and batch bound of the table's kind.
 */
public final class BenchCompactionAccess {

    private BenchCompactionAccess() {}

    /** One bounded production merge call for a cassette table, no {@code older_than} (files of any age). */
    public static String mergeSql(String tableName) {
        JoxetteProperties.Compaction c = new JoxetteProperties().getCompaction();
        boolean entity = tableName.startsWith("entity_");
        int targetMb = entity ? c.getEntity().getTargetFileSizeMb() : c.getGeneral().getTargetFileSizeMb();
        int batch = entity ? c.getEntity().getMaxCompactedFilesPerBatch() : c.getGeneral().getMaxCompactedFilesPerBatch();
        return CompactionService.mergeSql(tableName, targetMb * 1024L * 1024L, batch, Duration.ZERO);
    }

    /**
     * The production threshold run's per-table flush ({@code CompactionService.flushInlinedData}), one Parquet file per
     * partition touched.
     */
    public static String flushSql(String tableName) {
        return "CALL ducklake_flush_inlined_data('lake', table_name => '" + tableName.replace("'", "''") + "')";
    }

    /** Production {@code joxette.compaction.threshold.inlined-flush-rows}: a table above it is flushed by a threshold run. */
    public static long inlinedFlushRows() {
        return new JoxetteProperties().getCompaction().getThreshold().getInlinedFlushRows();
    }

    /** The production cap on bounded merge batches per table and run. */
    public static int maxBatchesPerRun(String tableName) {
        JoxetteProperties.Compaction c = new JoxetteProperties().getCompaction();
        return tableName.startsWith("entity_") ? c.getEntity().getMaxBatchesPerRun() : c.getGeneral().getMaxBatchesPerRun();
    }

    /** Production's file-count monitor ({@code joxette.compaction.threshold.*}), started on its own schedule. */
    public static AutoCloseable startFileCountMonitor(java.sql.Connection healthConn, JoxetteProperties props,
                                                      com.joxette.management.ConfigRepository config,
                                                      com.joxette.metrics.JoxetteMetrics metrics,
                                                      ThresholdCompactionTrigger trigger) {
        CassetteFileCountMonitor m = new CassetteFileCountMonitor(healthConn, props, config, metrics, trigger);
        m.start();
        return m::stop;
    }
}
