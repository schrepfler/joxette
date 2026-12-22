package com.joxette.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@ConfigurationProperties(prefix = "joxette")
public class JoxetteProperties {

    private Clustering clustering = new Clustering();
    private Catalog catalog = new Catalog();
    private Compaction compaction = new Compaction();
    private Retention retention = new Retention();
    private Reconciliation reconciliation = new Reconciliation();
    private Kafka kafka = new Kafka();
    private Recording recording = new Recording();
    private Threading threading = new Threading();
    private Replay replay = new Replay();
    private Bootstrap bootstrap = new Bootstrap();
    private S3 s3 = new S3();
    private ObjectStore objectStore = new ObjectStore();
    private StorageConsole storageConsole = new StorageConsole();
    private Security security = new Security();
    private Erasure erasure = new Erasure();
    private Telemetry telemetry = new Telemetry();
    private Index index = new Index();
    private Timeline timeline = new Timeline();
    private Sol sol = new Sol();
    private Reroute reroute = new Reroute();

    /**
     * This node's roles ({@code JOXETTE_ROLES}, comma-separated). Unset, empty or {@code all}
     * means every role. Also passed to Pekko as {@code pekko.cluster.roles}. Only
     * {@code compaction} is enforced; see {@link NodeRoles}.
     */
    private List<String> roles = new ArrayList<>();

    // -----------------------------------------------------------------------
    // Clustering
    // -----------------------------------------------------------------------

    /**
     * How this process joins a Pekko cluster.
     *
     * <ul>
     *   <li>{@code CATALOG} (default) — each process self-joins a one-member
     *       cluster. Cross-process coordination is via the shared catalog
     *       ({@code compaction_locks} + the heartbeat registry) and the Kafka
     *       consumer group, not Pekko. Zero infrastructure; correct on a single
     *       node and the only safe option with an embedded catalog. This is the
     *       behaviour for all local dev and tests.</li>
     *   <li>{@code PEKKO_MANAGEMENT} — Cluster Bootstrap forms a real shared
     *       cluster via {@code kubernetes-api} discovery, and the
     *       {@code ClusterSingleton} compaction actor becomes genuinely
     *       cluster-wide (k8s-lease-backed split-brain resolver). Requires the
     *       app to run in Kubernetes with the RBAC and headless Service from
     *       {@code docs/operator-design.md} §8.2.</li>
     * </ul>
     */
    public enum ClusteringMode { CATALOG, PEKKO_MANAGEMENT }

    public static class Clustering {
        /** Cluster-formation strategy. Default {@code CATALOG} (self-join). */
        private ClusteringMode mode = ClusteringMode.CATALOG;

        /** Pekko Management HTTP port (Cluster Bootstrap contact point + health). */
        private int managementPort = 7626;

        /**
         * Label selector used by {@code kubernetes-api} discovery to find sibling
         * pods, with a single {@code %s} placeholder filled by {@link #serviceName}.
         * Pekko default is {@code "app=%s"}.
         */
        private String podLabelSelector = "app.kubernetes.io/name=%s";

        /**
         * Service / app name substituted into {@link #podLabelSelector}. Defaults
         * to {@code joxette}; the operator/Helm chart sets it per JoxetteCluster.
         */
        private String serviceName = "joxette";

        /**
         * Minimum number of contact points Cluster Bootstrap must observe before
         * forming or joining a cluster. Set to the initial replica count of the
         * recorder/compaction tier. {@code 1} allows single-pod bootstrap.
         */
        private int requiredContactPointNr = 1;

        public ClusteringMode getMode() { return mode; }
        public void setMode(ClusteringMode mode) { this.mode = mode; }

        public int getManagementPort() { return managementPort; }
        public void setManagementPort(int managementPort) { this.managementPort = managementPort; }

        public String getPodLabelSelector() { return podLabelSelector; }
        public void setPodLabelSelector(String podLabelSelector) { this.podLabelSelector = podLabelSelector; }

        public String getServiceName() { return serviceName; }
        public void setServiceName(String serviceName) { this.serviceName = serviceName; }

        public int getRequiredContactPointNr() { return requiredContactPointNr; }
        public void setRequiredContactPointNr(int n) { this.requiredContactPointNr = n; }
    }

    // -----------------------------------------------------------------------
    // Catalog
    // -----------------------------------------------------------------------

    public static class Catalog {
        /** Path to the DuckLake catalog file (DuckDB). */
        private String path = "./data/joxette.ducklake";
        /** Root path on object storage where Parquet files are written. */
        private String objectStoragePath;
        /**
         * Whether to automatically run {@code ducklake_migrate()} on startup (DuckLake 1.0+).
         * Set to {@code false} in environments where catalog schema changes require prior approval.
         */
        private boolean autoMigrate = true;
        /**
         * When {@code true}, enables DuckLakeMetadata catalog query tracing (DuckLake 1.0+).
         * Activates {@code SET logging_type = 'DuckLakeMetadata'} and
         * {@code SET logging_level = 'DEBUG'} immediately after the DuckLake extension is
         * attached, so that per-query elapsed times are recorded for all subsequent catalog
         * operations (ATTACH, {@code ducklake_migrate()}, schema setup).  Accumulated log
         * entries are drained to SLF4J under the {@code com.joxette.catalog.ducklake} logger
         * at DEBUG level after startup completes.
         *
         * <p>Defaults to {@code false} — zero overhead in production unless explicitly enabled.
         * To see the output, also set:
         * <pre>logging.level.com.joxette.catalog.ducklake: DEBUG</pre>
         */
        private boolean metadataQueryLogging = false;
        /**
         * DuckLake's {@code data_inlining_row_limit}, applied with
         * {@code CALL lake.set_option('data_inlining_row_limit', N)} after ATTACH (persisted in
         * the catalog, global scope). An insert of at most this many rows into a cassette table
         * is kept in the catalog database instead of being written to Parquet; the rows reach
         * Parquet later, one file per partition, when they are flushed (see
         * {@code joxette.compaction.threshold.inlined-flush-rows} and the daily compaction run).
         *
         * <p>This is the single source of truth for inlining. Default {@value #DEFAULT_INLINING_ROW_LIMIT}:
         * a write batch fans out over every {@code (bucket, month)} partition it touches, so with
         * DuckLake's own default of 10 rows a 140-row batch to a 256-bucket entity table becomes
         * ~75 one-row Parquet files. {@code 0} disables inlining (always write Parquet);
         * {@code null} leaves whatever value the catalog already holds.
         */
        private Integer inliningRowLimit = DEFAULT_INLINING_ROW_LIMIT;

        public static final int DEFAULT_INLINING_ROW_LIMIT = 2000;
        /**
         * DuckDB's {@code memory_limit} for the process's database instance (the shared connection
         * and every {@code duplicate()} of it), applied with {@code SET memory_limit} right after
         * the connection opens. Unset keeps DuckDB's default of 80 % of the machine's (or the
         * container's) RAM, which is on top of the JVM heap, so a process left unbounded on both
         * can take most of the host. At least 1 MB. Env: {@code JOXETTE_CATALOG_MEMORYLIMIT}
         * (e.g. {@code 8GB}).
         */
        private DataSize memoryLimit;

        /** Optional S3-compatible storage credentials and endpoint. */
        private S3 s3 = new S3();

        /**
         * When set, starts the DuckDB Quack server on the embedded connection so
         * external tools (DBeaver, another Joxette process, duckdb CLI) can connect.
         * Only meaningful when the backend is EMBEDDED_DUCKDB — ignored otherwise.
         */
        private Quack quack = new Quack();

        public String getPath() { return path; }
        public void setPath(String path) { this.path = path; }

        public String getObjectStoragePath() { return objectStoragePath; }
        public void setObjectStoragePath(String objectStoragePath) { this.objectStoragePath = objectStoragePath; }

        public boolean isAutoMigrate() { return autoMigrate; }
        public void setAutoMigrate(boolean autoMigrate) { this.autoMigrate = autoMigrate; }

        public boolean isMetadataQueryLogging() { return metadataQueryLogging; }
        public void setMetadataQueryLogging(boolean metadataQueryLogging) { this.metadataQueryLogging = metadataQueryLogging; }

        public Integer getInliningRowLimit() { return inliningRowLimit; }
        public DataSize getMemoryLimit() { return memoryLimit; }
        public void setMemoryLimit(DataSize memoryLimit) { this.memoryLimit = memoryLimit; }
        public void setInliningRowLimit(Integer inliningRowLimit) { this.inliningRowLimit = inliningRowLimit; }

        public S3 getS3() { return s3; }
        public void setS3(S3 s3) { this.s3 = s3; }

        public Quack getQuack() { return quack; }
        public void setQuack(Quack quack) { this.quack = quack; }

        public static class Quack {
            /** Whether to enable the DuckDB Quack server on the embedded connection. */
            private boolean enabled = false;
            /** TCP port the Quack server listens on. Default 9999. */
            private int port = 9999;
            /** Optional auth token required by connecting clients. Null = no auth. */
            private String token = null;

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public int getPort() { return port; }
            public void setPort(int port) { this.port = port; }

            public String getToken() { return token; }
            public void setToken(String token) { this.token = token; }
        }

        public static class S3 {
            /** S3 endpoint host (and optional port), e.g. {@code localhost:9000}. */
            private String endpoint;
            private String accessKeyId;
            private String secretAccessKey;
            private boolean useSsl = true;
            /** {@code "path"} or {@code "vhost"} (default: vhost). */
            private String urlStyle = "vhost";

            public String getEndpoint() { return endpoint; }
            public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

            public String getAccessKeyId() { return accessKeyId; }
            public void setAccessKeyId(String accessKeyId) { this.accessKeyId = accessKeyId; }

            public String getSecretAccessKey() { return secretAccessKey; }
            public void setSecretAccessKey(String secretAccessKey) { this.secretAccessKey = secretAccessKey; }

            public boolean isUseSsl() { return useSsl; }
            public void setUseSsl(boolean useSsl) { this.useSsl = useSsl; }

            public String getUrlStyle() { return urlStyle; }
            public void setUrlStyle(String urlStyle) { this.urlStyle = urlStyle; }
        }
    }

    // -----------------------------------------------------------------------
    // Inline buffering
    // -----------------------------------------------------------------------


    // -----------------------------------------------------------------------
    // Compaction
    // -----------------------------------------------------------------------

    public static class Compaction {
        /**
         * Whether to run the scheduled compaction and retention jobs on this node. They run
         * only on nodes that also have the {@code compaction} role ({@code joxette.roles};
         * unset means all roles). Cross-node safety is guaranteed by the
         * {@code compaction_locks} catalog table regardless of how many nodes run compaction.
         * {@code false} stops the cron and the file-count monitor but leaves
         * {@code POST /compaction/trigger} working on a node that can reach the singleton.
         */
        private boolean enabled = true;

        /**
         * Base URL of the compaction tier, e.g. the Helm chart's
         * {@code http://<release>-compaction:8080}. In catalog clustering mode a node without
         * the {@code compaction} role forwards {@code POST /compaction/trigger} to
         * {@code <endpoint>/v1/compaction/trigger} and relays the answer. Unset = no forwarding
         * (503 on such nodes).
         */
        private String triggerEndpoint;

        /**
         * Cron expression for the scheduled compaction run.
         * Uses Spring 6-field format: {@code <sec> <min> <hour> <dom> <month> <dow>}.
         * Default: daily at 03:00:00.
         */
        private String schedule = "0 0 3 * * *";
        private Entity entity = new Entity();
        private General general = new General();
        /**
         * Time-to-live for a distributed compaction lock, in minutes.
         *
         * <p>A background heartbeat calls {@code CompactionLockManager.refresh} every
         * {@code CompactionLockManager.HEARTBEAT_INTERVAL_MINUTES} (10 min) on the main
         * shared connection, which is a different connection object from the one entity
         * compaction merges run on (see {@code CompactionService}'s "Connection isolation"
         * javadoc), so a tick can land while a merge is still executing rather than
         * queuing behind it. <b>This TTL is still the real safety margin</b> against a
         * run outliving its lock and being stolen by another instance mid-run: it must
         * comfortably exceed the worst-case end-to-end duration of one entity type's
         * <em>whole</em> compaction run — every bounded batch {@code CompactionService
         * .mergeInBatches} issues back-to-back, not just one call — for your data
         * volumes. 4 hours (240 min) is the default, sized for entity buckets that have
         * accumulated a backlog (compaction runs once daily with a 30-day lookback).
         *
         * <p>Set lower only when compaction targets are reliably fast and you want
         * stale locks from crashed instances to be reclaimed sooner. Set higher if your
         * merges routinely run longer than a few hours.
         */
        private int lockTtlMinutes = 240;

        /**
         * Whether an inlined-data flush (threshold, cron/manual, topic compact, {@code known_entities} rebuilds) that
         * keeps losing its commit conflict to the recorders runs once more as a write-channel maintenance task. That
         * flush pauses recording of every topic for its whole length (on object storage seconds to about a minute per
         * table, one table after another) and delays other maintenance work queued behind it (a GDPR erase waits at
         * most 30 s and then answers 503 with nothing deleted). {@code false}: such a flush gives up and the rows stay
         * inlined until a flush wins.
         */
        private boolean pausedFlushEnabled = true;

        /**
         * How old an instance's {@code InstanceRecord.lastHeartbeat()} must be, in
         * minutes, before {@code CompactionLockManager.cleanLocksForDeadInstances()}
         * treats that instance as dead and reclaims its locks.
         *
         * <p><b>Deliberately independent of {@code InstanceRegistry}'s own
         * {@code ALIVE_THRESHOLD} (90 seconds) / {@code STALE_THRESHOLD} (2 minutes).</b>
         * Those thresholds exist for a different purpose: giving {@code GET /instances}
         * a human-facing "is this dashboard row fresh" signal and reaping long-dead rows
         * at startup. They are tuned for the ~30-second heartbeat cadence and have no
         * awareness of how long a compaction run can legitimately take — entity
         * compaction now runs on its own dedicated connection (see
         * {@code CompactionService}'s "Connection isolation" javadoc) so
         * {@code InstanceRegistry.sendHeartbeat()} on the main connection is no longer
         * blocked by an in-progress merge the way it once was, but a whole compaction
         * run (many bounded batches back-to-back, see {@code CompactionService
         * .mergeInBatches}) can still legitimately take minutes to hours against a large
         * backlog. Reusing the 90-second "alive" threshold for lock reclamation would let
         * one instance steal another's lock — and corrupt the merge — the moment a
         * legitimate long run happened to straddle it, which is routine (see
         * {@link #lockTtlMinutes}'s default of 240 minutes for how long a real run can take).
         *
         * <p>This threshold must instead be generous enough that it is never crossed by
         * a live instance's heartbeat gap alone — only by an instance that has actually
         * crashed or been rescheduled. Default 30 minutes: comfortably longer than any
         * single merge should block a heartbeat, comfortably shorter than
         * {@link #lockTtlMinutes}'s 240-minute default, so a dead instance's lock is
         * usually reclaimed by this check well before the TTL would have expired it
         * anyway.
         */
        private int deadInstanceThresholdMinutes = 30;

        /**
         * How long an old (superseded-by-merge) snapshot is kept before it is
         * expired and its files become eligible for cleanup, in hours.
         *
         * <p>{@code ducklake_merge_adjacent_files} does not delete the files it
         * replaces — DuckLake keeps them for time travel until their snapshot
         * is explicitly expired. Without this step, every compaction run leaks
         * disk space equal to whatever it just merged. Trades off disk space
         * held by superseded files (higher = more retained history) against
         * the time-travel/restore window (lower = less history available via
         * {@code GET /cassettes/snapshots} restore).
         */
        private int snapshotRetentionHours = 24;

        private Threshold threshold = new Threshold();

        /**
         * File-count-triggered compaction, in addition to the cron run. Every
         * {@link #checkInterval} {@code CassetteFileCountMonitor} reads each cassette table's
         * live data-file count and inlined row count from the DuckLake catalog and, for tables
         * over {@link Entity#maxFiles} / {@link General#maxFiles} or {@link #inlinedFlushRows},
         * asks the compaction singleton for a {@code threshold} run scoped to those tables.
         * The run shares the singleton and the per-table catalog locks with the cron run, so
         * the two never overlap.
         */
        public static class Threshold {
            /** Master switch for the monitor (gauges and triggering). */
            private boolean enabled = true;
            /** How often the catalog is checked. */
            private Duration checkInterval = Duration.ofMinutes(5);
            /**
             * {@code older_than} for threshold merges, in minutes; {@code 0} merges every file
             * regardless of age. Only tables over a file-count limit are merged (tables over
             * {@link #inlinedFlushRows} alone are just flushed). The cron's day-scale lookback is
             * what leaves a catch-up burst fragmented for a day, so threshold merges take recent
             * files too. Trade-off: {@code ducklake_merge_adjacent_files} rewrites a partition's
             * existing files below {@code target-file-size-mb} together with the new ones, so a
             * hot current-month/day partition is rewritten on every threshold merge; that is why
             * merges are limited to tables over the file-count limit and backed off by
             * {@link #retriggerGrowthFiles}. DuckLake inserts never conflict with a merge or
             * flush, so ingestion is unaffected.
             */
            private int lookbackMinutes = 0;
            /**
             * Back-off for tables a threshold merge can't bring under the limit (e.g. more
             * partitions than {@code max-files}, held locks, failing batches): once a merge was
             * requested at N files and the count has not dropped below N since, the table is not
             * merged again until it has grown to N + this many files. Its inlined rows are still
             * flushed. {@code 0} re-triggers on every check.
             */
            private long retriggerGrowthFiles = 5_000;

            public long getRetriggerGrowthFiles() { return retriggerGrowthFiles; }
            public void setRetriggerGrowthFiles(long retriggerGrowthFiles) {
                this.retriggerGrowthFiles = Math.max(0, retriggerGrowthFiles);
            }
            /**
             * A table whose inlined (not yet flushed) rows exceed this is flushed to Parquet by
             * a threshold run (one file per partition touched; no merge). Bounds catalog growth from
             * {@code joxette.catalog.inlining-row-limit}; everything else is flushed by the
             * daily compaction run. {@code 0} disables row-count-triggered flushes.
             */
            private long inlinedFlushRows = 50_000;

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public Duration getCheckInterval() { return checkInterval; }
            public void setCheckInterval(Duration checkInterval) { this.checkInterval = checkInterval; }

            public int getLookbackMinutes() { return lookbackMinutes; }
            public void setLookbackMinutes(int lookbackMinutes) {
                if (lookbackMinutes < 0) {
                    throw new IllegalArgumentException("lookback-minutes must be >= 0, was " + lookbackMinutes);
                }
                this.lookbackMinutes = lookbackMinutes;
            }

            public long getInlinedFlushRows() { return inlinedFlushRows; }
            public void setInlinedFlushRows(long inlinedFlushRows) { this.inlinedFlushRows = Math.max(0, inlinedFlushRows); }
        }

        public Threshold getThreshold() { return threshold; }
        public void setThreshold(Threshold threshold) { this.threshold = threshold; }

        public static class Entity {
            private int minFilesPerBucket = 10;
            private int targetFileSizeMb = 256;
            /**
             * Merge only files that entered the lake more than this many days ago, so
             * compaction leaves files still being added to by inline flushes alone. Passed
             * to {@code ducklake_merge_adjacent_files} as {@code older_than}; 0 = no limit.
             */
            private int lookbackDays = 1;
            /**
             * Parquet row-group memory budget applied during entity cassette merges
             * (DuckDB 1.5.3+ {@code write_buffer_row_group_memory_limit}).
             *
             * <p>Issued as {@code SET write_buffer_row_group_memory_limit = 'NMB'} inside
             * the same {@code synchronized(duckDB)} block before each
             * {@code ducklake_merge_adjacent_files} call.  Capping the per-row-group
             * buffer prevents OOM when a single bucket contains millions of rows — DuckDB
             * flushes the row group to Parquet once this memory threshold is reached rather
             * than waiting for the default row-count trigger.
             *
             * <p>Defaults to {@code 256} (matching {@code target-file-size-mb}) so output
             * row groups never exceed the target file size in memory before being spilled.
             * Set to {@code 0} to leave the DuckDB default in place (useful for
             * benchmarking or when the DuckDB version predates 1.5.3).
             */
            private int rowGroupMemoryLimitMb = 256;

            /**
             * Caps a single {@code ducklake_merge_adjacent_files} call to at most this many
             * compacted-file operations, via the function's own {@code max_compacted_files}
             * parameter.
             *
             * <p>Exists to bound the blast radius of a transient object-store read failure.
             * A call with no cap scans essentially every file in the table — verified against
             * ~184K real production files, even a low per-request httpfs failure rate becomes
             * near-certain to hit <em>somewhere</em> across that many reads, and the entire
             * call's progress is lost on the first failure, every single run. Bounding each
             * call to a handful of compacted files means one bad read costs one small batch,
             * not the whole table, and {@code CompactionService} retries just that batch
             * before moving on. See {@code CompactionService.mergeInBatches}.
             */
            private int maxCompactedFilesPerBatch = 8;

            /**
             * Safety cap on how many bounded batches (see {@link #maxCompactedFilesPerBatch})
             * one compaction run will issue for a single entity type, in case
             * {@code files_processed} never reaches zero. Not a throttle operators are
             * expected to tune day-to-day — a run that hits this cap simply leaves the rest
             * for the next scheduled or triggered run.
             */
            private int maxBatchesPerRun = 1000;

            /**
             * Live Parquet data files in one entity cassette table above which
             * {@code CassetteFileCountMonitor} triggers a threshold compaction run for that
             * entity type, instead of waiting for the cron. {@code 0} disables the trigger
             * for entity tables.
             */
            private int maxFiles = 20_000;

            public int getMaxFiles() { return maxFiles; }
            public void setMaxFiles(int maxFiles) { this.maxFiles = Math.max(0, maxFiles); }

            public int getMinFilesPerBucket() { return minFilesPerBucket; }
            public void setMinFilesPerBucket(int minFilesPerBucket) { this.minFilesPerBucket = minFilesPerBucket; }

            public int getTargetFileSizeMb() { return targetFileSizeMb; }
            public void setTargetFileSizeMb(int targetFileSizeMb) { this.targetFileSizeMb = targetFileSizeMb; }

            public int getLookbackDays() { return lookbackDays; }
            public void setLookbackDays(int lookbackDays) { this.lookbackDays = requireNonNegativeLookback(lookbackDays); }

            public int getRowGroupMemoryLimitMb() { return rowGroupMemoryLimitMb; }
            public void setRowGroupMemoryLimitMb(int rowGroupMemoryLimitMb) {
                this.rowGroupMemoryLimitMb = rowGroupMemoryLimitMb;
            }

            public int getMaxCompactedFilesPerBatch() { return maxCompactedFilesPerBatch; }
            public void setMaxCompactedFilesPerBatch(int maxCompactedFilesPerBatch) {
                this.maxCompactedFilesPerBatch = maxCompactedFilesPerBatch;
            }

            public int getMaxBatchesPerRun() { return maxBatchesPerRun; }
            public void setMaxBatchesPerRun(int maxBatchesPerRun) { this.maxBatchesPerRun = maxBatchesPerRun; }
        }

        public static class General {
            private boolean enabled = false;
            private int minFilesPerPartition = 20;
            private int targetFileSizeMb = 256;
            /**
             * Merge only files that entered the lake more than this many days ago, so
             * compaction leaves files still being added to by inline flushes alone. Passed
             * to {@code ducklake_merge_adjacent_files} as {@code older_than}; 0 = no limit.
             */
            private int lookbackDays = 1;
            /** As {@link Entity#maxCompactedFilesPerBatch}, for general cassette tables. */
            private int maxCompactedFilesPerBatch = 8;
            /** As {@link Entity#maxBatchesPerRun}, per general cassette topic. */
            private int maxBatchesPerRun = 1000;
            /**
             * As {@link Entity#maxFiles}, for one general cassette table. A threshold run
             * compacts that topic even when {@link #enabled} is {@code false} (which only
             * governs the cron run). {@code 0} disables the trigger for general tables.
             */
            private int maxFiles = 20_000;

            public int getMaxFiles() { return maxFiles; }
            public void setMaxFiles(int maxFiles) { this.maxFiles = Math.max(0, maxFiles); }

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public int getMinFilesPerPartition() { return minFilesPerPartition; }
            public void setMinFilesPerPartition(int minFilesPerPartition) { this.minFilesPerPartition = minFilesPerPartition; }

            public int getTargetFileSizeMb() { return targetFileSizeMb; }
            public void setTargetFileSizeMb(int targetFileSizeMb) { this.targetFileSizeMb = targetFileSizeMb; }

            public int getLookbackDays() { return lookbackDays; }
            public void setLookbackDays(int lookbackDays) { this.lookbackDays = requireNonNegativeLookback(lookbackDays); }

            public int getMaxCompactedFilesPerBatch() { return maxCompactedFilesPerBatch; }
            public void setMaxCompactedFilesPerBatch(int maxCompactedFilesPerBatch) {
                this.maxCompactedFilesPerBatch = maxCompactedFilesPerBatch;
            }

            public int getMaxBatchesPerRun() { return maxBatchesPerRun; }
            public void setMaxBatchesPerRun(int maxBatchesPerRun) { this.maxBatchesPerRun = maxBatchesPerRun; }
        }

        public String getTriggerEndpoint() { return triggerEndpoint; }
        public void setTriggerEndpoint(String triggerEndpoint) { this.triggerEndpoint = triggerEndpoint; }

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public String getSchedule() { return schedule; }
        public void setSchedule(String schedule) { this.schedule = schedule; }

        public Entity getEntity() { return entity; }
        public void setEntity(Entity entity) { this.entity = entity; }

        public General getGeneral() { return general; }
        public void setGeneral(General general) { this.general = general; }

        public int getLockTtlMinutes() { return lockTtlMinutes; }
        public boolean isPausedFlushEnabled() { return pausedFlushEnabled; }
        public void setPausedFlushEnabled(boolean pausedFlushEnabled) { this.pausedFlushEnabled = pausedFlushEnabled; }
        public void setLockTtlMinutes(int lockTtlMinutes) { this.lockTtlMinutes = lockTtlMinutes; }

        public int getDeadInstanceThresholdMinutes() { return deadInstanceThresholdMinutes; }
        public void setDeadInstanceThresholdMinutes(int deadInstanceThresholdMinutes) {
            this.deadInstanceThresholdMinutes = deadInstanceThresholdMinutes;
        }

        public int getSnapshotRetentionHours() { return snapshotRetentionHours; }
        public void setSnapshotRetentionHours(int snapshotRetentionHours) {
            this.snapshotRetentionHours = snapshotRetentionHours;
        }
    }

    // -----------------------------------------------------------------------
    // Retention
    // -----------------------------------------------------------------------

    public static class Retention {
        /**
         * Cron expression for the scheduled retention enforcement run.
         * Uses Spring 6-field format: {@code <sec> <min> <hour> <dom> <month> <dow>}.
         * Default: daily at 01:00:00 (runs two hours before compaction at 03:00).
         */
        private String schedule = "0 0 1 * * *";
        /**
         * Delete-marker ratio threshold passed to {@code ducklake_rewrite_data_files}
         * as {@code delete_threshold} when reclaiming files after a bulk retention
         * delete. A table's Parquet files are rewritten (tombstoned rows physically
         * dropped) once this fraction of rows in a file are marked deleted.
         * Default {@code 0.1} (10%).
         */
        private double rewriteDeleteThreshold = 0.1;

        /**
         * Caps one {@code ducklake_rewrite_data_files} call via its {@code max_compacted_files}
         * parameter, which bounds the files a call writes (it may read more). Same reason as
         * compaction's {@code max-compacted-files-per-batch}: a failed object-store read then
         * costs one small batch, retried, instead of the whole table's rewrite.
         */
        private int maxRewrittenFilesPerBatch = 8;

        /** Safety cap on bounded rewrite calls per table per retention run. */
        private int maxBatchesPerRun = 1000;

        public int getMaxRewrittenFilesPerBatch() { return maxRewrittenFilesPerBatch; }
        public void setMaxRewrittenFilesPerBatch(int maxRewrittenFilesPerBatch) {
            this.maxRewrittenFilesPerBatch = maxRewrittenFilesPerBatch;
        }

        public int getMaxBatchesPerRun() { return maxBatchesPerRun; }
        public void setMaxBatchesPerRun(int maxBatchesPerRun) { this.maxBatchesPerRun = maxBatchesPerRun; }

        public String getSchedule() { return schedule; }
        public void setSchedule(String schedule) { this.schedule = schedule; }

        public double getRewriteDeleteThreshold() { return rewriteDeleteThreshold; }
        public void setRewriteDeleteThreshold(double rewriteDeleteThreshold) {
            this.rewriteDeleteThreshold = rewriteDeleteThreshold;
        }
    }

    // -----------------------------------------------------------------------
    // Reconciliation
    // -----------------------------------------------------------------------

    public static class Reconciliation {
        /**
         * Whether to run the scheduled catalog/object-storage reconciliation
         * audit on this node. The {@code POST /compaction/trigger-reconciliation}
         * endpoint remains available regardless of this flag.
         */
        private boolean enabled = true;

        /**
         * Cron expression for the scheduled reconciliation run.
         * Uses Spring 6-field format: {@code <sec> <min> <hour> <dom> <month> <dow>}.
         * Default: daily at 04:00:00 — after retention (01:00) and compaction (03:00),
         * so the scan reflects a settled catalog rather than racing either job.
         */
        private String schedule = "0 0 4 * * *";

        /**
         * DuckDB {@code http_timeout} (seconds) applied only while an object-storage-touching
         * reconciliation call is in flight ({@code ducklake_delete_orphaned_files},
         * {@code ducklake_list_files}, {@code glob()}, {@code parquet_file_metadata},
         * {@code ducklake_add_data_files}) — restored to DuckDB's built-in default
         * afterwards. This, not JDBC {@code Statement.cancel()}/{@code setQueryTimeout()},
         * is the actual cancellation mechanism: empirically verified that a genuinely
         * wedged (accept-but-never-respond) S3 connection does NOT unblock via
         * {@code cancel()}/{@code setQueryTimeout()} — DuckDB's interrupt flag is only
         * checked between rows, which a stuck native socket read never reaches — but
         * DOES unblock via {@code http_timeout}, which httpfs enforces on the HTTP client
         * itself.
         */
        private int objectStorageTimeoutSeconds = 60;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public String getSchedule() { return schedule; }
        public void setSchedule(String schedule) { this.schedule = schedule; }

        public int getObjectStorageTimeoutSeconds() { return objectStorageTimeoutSeconds; }
        public void setObjectStorageTimeoutSeconds(int objectStorageTimeoutSeconds) {
            this.objectStorageTimeoutSeconds = objectStorageTimeoutSeconds;
        }
    }

    // -----------------------------------------------------------------------
    // Kafka
    // -----------------------------------------------------------------------

    public static class Kafka {
        private String bootstrapServers = "localhost:9092";
        private List<BrokerEntry> brokers = new ArrayList<>();
        /** Shared consumer group for all recorder instances (default: {@code joxette-recorder}). */
        private String consumerGroup = "joxette-recorder";
        /**
         * Consumer group used by the entity-router role when running independently;
         * shares the recorder group when both roles run on the same instance
         * (default: {@code joxette-entity-router}).
         */
        private String entityConsumerGroup = "joxette-entity-router";
        /**
         * Kafka consumer group protocol.  {@code consumer} enables KIP-848 server-side
         * rebalance (auto-negotiates, falls back to classic on older brokers).
         * {@code classic} forces the legacy eager/cooperative protocol.
         * Default: {@code consumer}.
         */
        private String groupProtocol = "consumer";
        /**
         * Minimum bytes the broker must have available before responding to a fetch request.
         * Higher values reduce fetch round-trips during deep catchup but add latency when
         * near-pace with production (the broker waits up to {@code fetchMaxWaitMs} to fill
         * the quota even if only a few new messages exist).
         * Default: {@code 1} — respond immediately (Kafka default). Raise to e.g. {@code 65536}
         * only for dedicated catchup nodes.
         */
        private int fetchMinBytes = 1;
        /**
         * Maximum time the broker will block a fetch request waiting for {@code fetchMinBytes}
         * to be available. Acts as a safety valve so quiet topics don't stall.
         * Default: {@code 100} ms.
         */
        private int fetchMaxWaitMs = 100;
        /**
         * Maximum records returned by a single {@code poll()} call across all assigned
         * partitions. Higher values reduce poll round-trips during catchup.
         * Default: {@code 2000} (Kafka default is 500).
         */
        private int maxPollRecords = 2000;
        /**
         * Maximum bytes the server returns per partition in a fetch request.
         * Default: {@code 1048576} (1 MB — Kafka default). Raising this increases
         * throughput on local/fast links but risks exceeding {@code request.timeout.ms}
         * on slow VPN or inter-datacenter links, causing repeated disconnects.
         * Only raise when {@code request.timeout.ms} is increased proportionally.
         */
        private int maxPartitionFetchBytes = 1024 * 1024;
        /**
         * {@code receive.buffer.bytes} — the consumer's TCP receive buffer (SO_RCVBUF).
         * Each broker connection can have at most this many bytes in flight per round trip,
         * so throughput is capped at roughly {@code receiveBufferBytes / RTT}: Kafka's 64 KB
         * default allows only ~1 MB/s at a 60 ms RTT (VPN, Tailscale, cross-region), however
         * much bandwidth the link has.
         * Default: {@code -1} — let the OS size and auto-tune the buffer.
         */
        private int receiveBufferBytes = -1;
        /**
         * {@code max.poll.interval.ms} — how long Kafka tolerates a consumer going quiet
         * between {@code poll()} calls before triggering a group rebalance.
         *
         * <p>Entity-routed batches call {@code KnownEntitiesRepository.upsertBatch()} on the
         * consumer's own virtual thread, and that call runs under the single shared
         * {@code synchronized(duckDB)} connection lock — the same lock
         * {@code CompactionService} (merge), {@code RetentionService} (rewrite), and
         * {@code CassetteLifecycleService} (snapshot/restore) hold for the duration of their
         * own operations, which can legitimately run for minutes. If one of those operations
         * is mid-hold when the consumer thread needs the lock, the consumer's next
         * {@code poll()} is delayed by however long it waits for the monitor.
         *
         * <p>Kafka's own default (5 minutes, i.e. 300000) assumes no such contention and is
         * not a safe floor here — see {@code docs/write-resilience.md} "Kafka consumer poll
         * interval vs. shared-connection lock contention" for the full reasoning. Default
         * here is {@code 900000} (15 minutes): comfortably above the realistic minutes-scale
         * duration of a merge/rewrite/snapshot lock hold, while staying well short of
         * {@code lock-ttl-minutes}' 240-minute worst-case ceiling — a consumer that is
         * genuinely stuck (not just waiting on a slow-but-legitimate lock holder) should
         * still trigger a rebalance in a reasonable time rather than being masked for hours.
         */
        private int maxPollIntervalMs = 900_000;

        public String getBootstrapServers() { return bootstrapServers; }
        public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

        public List<BrokerEntry> getBrokers() { return brokers; }
        public void setBrokers(List<BrokerEntry> brokers) { this.brokers = brokers; }

        public String getConsumerGroup() { return consumerGroup; }
        public void setConsumerGroup(String consumerGroup) { this.consumerGroup = consumerGroup; }

        public String getEntityConsumerGroup() { return entityConsumerGroup; }
        public void setEntityConsumerGroup(String entityConsumerGroup) { this.entityConsumerGroup = entityConsumerGroup; }

        public String getGroupProtocol() { return groupProtocol; }
        public void setGroupProtocol(String groupProtocol) { this.groupProtocol = groupProtocol; }

        public int getFetchMinBytes() { return fetchMinBytes; }
        public void setFetchMinBytes(int fetchMinBytes) { this.fetchMinBytes = fetchMinBytes; }

        public int getFetchMaxWaitMs() { return fetchMaxWaitMs; }
        public void setFetchMaxWaitMs(int fetchMaxWaitMs) { this.fetchMaxWaitMs = fetchMaxWaitMs; }

        public int getMaxPollRecords() { return maxPollRecords; }
        public void setMaxPollRecords(int maxPollRecords) { this.maxPollRecords = maxPollRecords; }

        public int getMaxPartitionFetchBytes() { return maxPartitionFetchBytes; }
        public void setMaxPartitionFetchBytes(int maxPartitionFetchBytes) { this.maxPartitionFetchBytes = maxPartitionFetchBytes; }

        public int getReceiveBufferBytes() { return receiveBufferBytes; }
        public void setReceiveBufferBytes(int receiveBufferBytes) { this.receiveBufferBytes = receiveBufferBytes; }

        public int getMaxPollIntervalMs() { return maxPollIntervalMs; }
        public void setMaxPollIntervalMs(int maxPollIntervalMs) { this.maxPollIntervalMs = maxPollIntervalMs; }

        public static class BrokerEntry {
            private String id = "default";
            private String bootstrapServers;
            private String securityProtocol = "PLAINTEXT";
            private String saslMechanism;
            private String saslUsername;
            private String saslPassword;
            private String sslTruststorePath;
            private String sslTruststorePassword;
            private String sslKeystorePath;
            private String sslKeystorePassword;

            public String getId() { return id; }
            public void setId(String id) { this.id = id; }

            public String getBootstrapServers() { return bootstrapServers; }
            public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

            public String getSecurityProtocol() { return securityProtocol; }
            public void setSecurityProtocol(String securityProtocol) { this.securityProtocol = securityProtocol; }

            public String getSaslMechanism() { return saslMechanism; }
            public void setSaslMechanism(String saslMechanism) { this.saslMechanism = saslMechanism; }

            public String getSaslUsername() { return saslUsername; }
            public void setSaslUsername(String saslUsername) { this.saslUsername = saslUsername; }

            public String getSaslPassword() { return saslPassword; }
            public void setSaslPassword(String saslPassword) { this.saslPassword = saslPassword; }

            public String getSslTruststorePath() { return sslTruststorePath; }
            public void setSslTruststorePath(String sslTruststorePath) { this.sslTruststorePath = sslTruststorePath; }

            public String getSslTruststorePassword() { return sslTruststorePassword; }
            public void setSslTruststorePassword(String sslTruststorePassword) { this.sslTruststorePassword = sslTruststorePassword; }

            public String getSslKeystorePath() { return sslKeystorePath; }
            public void setSslKeystorePath(String sslKeystorePath) { this.sslKeystorePath = sslKeystorePath; }

            public String getSslKeystorePassword() { return sslKeystorePassword; }
            public void setSslKeystorePassword(String sslKeystorePassword) { this.sslKeystorePassword = sslKeystorePassword; }
        }
    }

    // -----------------------------------------------------------------------
    // Recording
    // -----------------------------------------------------------------------

    public static class Recording {
        /**
         * Whether to start Kafka consumers on this node. Set {@code false} on nodes
         * dedicated to replay/analytics that should not consume Kafka partitions.
         * The catalog is still attached and all other endpoints remain active.
         */
        private boolean enabled = true;

        /** Maximum number of messages accumulated before writing a batch. */
        private int batchSize = 10_000;
        /** Maximum time (ms) to wait before flushing an incomplete batch. */
        private long batchTimeoutMs = 1_000;
        /** Initial backoff (ms) before the first recorder restart attempt. */
        private long retryInitialIntervalMs = 5_000;
        /** Exponential multiplier applied to the backoff after each failed attempt. */
        private double retryMultiplier = 2.0;
        /** Maximum backoff (ms) between recorder restart attempts. */
        private long retryMaxIntervalMs = 300_000;   // 5 minutes

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }

        public long getBatchTimeoutMs() { return batchTimeoutMs; }
        public void setBatchTimeoutMs(long batchTimeoutMs) { this.batchTimeoutMs = batchTimeoutMs; }

        public long getRetryInitialIntervalMs() { return retryInitialIntervalMs; }
        public void setRetryInitialIntervalMs(long v) { this.retryInitialIntervalMs = v; }

        public double getRetryMultiplier() { return retryMultiplier; }
        public void setRetryMultiplier(double v) { this.retryMultiplier = v; }

        public long getRetryMaxIntervalMs() { return retryMaxIntervalMs; }
        public void setRetryMaxIntervalMs(long v) { this.retryMaxIntervalMs = v; }
    }

    // -----------------------------------------------------------------------
    // Threading
    // -----------------------------------------------------------------------

    public static class Threading {
        /** Capacity of the bounded Jox channel feeding the single DuckDB write VT. */
        private int writeChannelCapacity = 128;
        /**
         * Thread type used for the compaction background job: {@code "virtual"} or
         * {@code "platform"}. Set to {@code platform} only if a compaction library holds a
         * monitor across I/O that would trigger virtual-thread pinning warnings.
         */
        private String compactionThreadType = "virtual";

        /** Initial backoff (ms) before the first write retry after an object-store failure. */
        private long writeRetryInitialMs = 1_000;
        /** Multiplicative factor applied to the backoff on each successive write retry. */
        private double writeRetryMultiplier = 2.0;
        /** Maximum backoff (ms) between write retry attempts. */
        private long writeRetryMaxMs = 60_000;
        /**
         * Maximum number of consecutive transient write failures before the drain VT
         * declares the sink FAILED and signals the actor supervisor to restart.
         * Set to -1 for unlimited retries (never escalate to actor restart).
         */
        private int writeRetryMaxAttempts = 10;
        /**
         * Number of consecutive non-retryable ("poison") write failures for the
         * SAME batch identity (same topic + per-partition starting offsets) before
         * the drain VT gives up retrying it, logs it at ERROR, and commits past it
         * so the topic keeps making progress instead of restarting forever.
         */
        private int quarantineAfterAttempts = 5;

        // NOTE: defaultSourceParallelism and topicParallelism were removed.
        // Each topic already gets its own TopicRecorder (one consumer group member per topic).
        // Intra-topic parallelism via multiple VTs is not implemented: all partitions for a
        // topic are handled by a single poll loop feeding the shared single-writer write channel.
        // The fetch throughput tunables (fetch.min.bytes, fetch.max.wait.ms) and a lower
        // batch-timeout-ms are the effective levers for catchup throughput.

        public int getWriteChannelCapacity() { return writeChannelCapacity; }
        public void setWriteChannelCapacity(int writeChannelCapacity) { this.writeChannelCapacity = writeChannelCapacity; }

        public String getCompactionThreadType() { return compactionThreadType; }
        public void setCompactionThreadType(String compactionThreadType) { this.compactionThreadType = compactionThreadType; }

        public long getWriteRetryInitialMs() { return writeRetryInitialMs; }
        public void setWriteRetryInitialMs(long v) { this.writeRetryInitialMs = v; }

        public double getWriteRetryMultiplier() { return writeRetryMultiplier; }
        public void setWriteRetryMultiplier(double v) { this.writeRetryMultiplier = v; }

        public long getWriteRetryMaxMs() { return writeRetryMaxMs; }
        public void setWriteRetryMaxMs(long v) { this.writeRetryMaxMs = v; }

        public int getWriteRetryMaxAttempts() { return writeRetryMaxAttempts; }
        public void setWriteRetryMaxAttempts(int v) { this.writeRetryMaxAttempts = v; }

        public int getQuarantineAfterAttempts() { return quarantineAfterAttempts; }
        public void setQuarantineAfterAttempts(int v) { this.quarantineAfterAttempts = v; }
    }

    // -----------------------------------------------------------------------
    // Replay
    // -----------------------------------------------------------------------

    public Reroute getReroute() { return reroute; }
    public void setReroute(Reroute reroute) { this.reroute = reroute; }

    // -----------------------------------------------------------------------
    // Re-route jobs (joxette.reroute.*)
    // -----------------------------------------------------------------------

    /** Tunables of re-route jobs (rebuilding recorded data under today's routing rules). */
    public static class Reroute {
        /** Longest explicit window; whole-topic jobs are not bound by it. */
        private Duration maxWindow = Duration.ofDays(31);
        /** Positions per segment of a window. */
        private long maxWindowMessages = 10_000_000L;
        /** Cap on the temporary tables of a segment. */
        private DataSize tempMax = DataSize.ofGigabytes(4);
        /** Upper bound of a chunk (chunks start at 2000). */
        private int chunkMessages = 50_000;
        /** Longest pause of a topic's recording per chunk. */
        private Duration pauseMax = Duration.ofSeconds(2);
        /** Minimum gap between two pauses; defaults to 5 x {@code pauseMax} when unset. */
        private Duration pauseMinGap;
        private Duration lockWait = Duration.ofMinutes(10);
        private Duration applyEndWait = Duration.ofMinutes(10);
        private Duration configSyncTimeout = Duration.ofMinutes(2);
        private int maxChunkAttempts = 20;
        /** Consecutive maintenance-queue enqueue failures before the job fails. */
        private int maxEnqueueFailures = 10;
        private int maxConcurrent = 1;
        /** Days finished jobs are kept. */
        private int historyDays = 90;
        /** First backoff after a commit conflict; doubles on each of the following retries. */
        private Duration conflictBackoff = Duration.ofMillis(200);
        /** How often a waiting job re-checks its condition (rules applied, write sink, locks, cancel). */
        private Duration pollInterval = Duration.ofMillis(200);
        /**
         * Rows a job writes to one lake table before it flushes that table's inlined rows to Parquet, as a maintenance
         * task on the write channel (one more recording pause, spaced by {@code pause-min-gap}); each segment's end
         * also flushes every table written since its last flush.
         */
        private long flushRows = 20_000L;
        /** Measured messages per hour a job rebuilds; turns the dialog's message count into a duration. */
        private long estimateMessagesPerHour = 350_000L;

        public Duration getMaxWindow() { return maxWindow; }
        public void setMaxWindow(Duration maxWindow) { this.maxWindow = maxWindow; }

        public long getMaxWindowMessages() { return maxWindowMessages; }
        public void setMaxWindowMessages(long maxWindowMessages) { this.maxWindowMessages = maxWindowMessages; }

        public DataSize getTempMax() { return tempMax; }
        public void setTempMax(DataSize tempMax) { this.tempMax = tempMax; }

        public int getChunkMessages() { return chunkMessages; }
        public void setChunkMessages(int chunkMessages) { this.chunkMessages = chunkMessages; }

        public Duration getPauseMax() { return pauseMax; }
        public void setPauseMax(Duration pauseMax) { this.pauseMax = pauseMax; }

        /** The configured gap, else 5 x {@code pauseMax}. */
        public Duration getPauseMinGap() { return pauseMinGap != null ? pauseMinGap : pauseMax.multipliedBy(5); }
        public void setPauseMinGap(Duration pauseMinGap) { this.pauseMinGap = pauseMinGap; }

        public Duration getLockWait() { return lockWait; }
        public void setLockWait(Duration lockWait) { this.lockWait = lockWait; }

        public Duration getApplyEndWait() { return applyEndWait; }
        public void setApplyEndWait(Duration applyEndWait) { this.applyEndWait = applyEndWait; }

        public Duration getConfigSyncTimeout() { return configSyncTimeout; }
        public void setConfigSyncTimeout(Duration configSyncTimeout) { this.configSyncTimeout = configSyncTimeout; }

        public int getMaxChunkAttempts() { return maxChunkAttempts; }
        public void setMaxChunkAttempts(int maxChunkAttempts) { this.maxChunkAttempts = maxChunkAttempts; }

        public int getMaxEnqueueFailures() { return maxEnqueueFailures; }
        public void setMaxEnqueueFailures(int maxEnqueueFailures) { this.maxEnqueueFailures = maxEnqueueFailures; }

        public int getMaxConcurrent() { return maxConcurrent; }
        public void setMaxConcurrent(int maxConcurrent) { this.maxConcurrent = maxConcurrent; }

        public int getHistoryDays() { return historyDays; }
        public void setHistoryDays(int historyDays) { this.historyDays = historyDays; }

        public Duration getConflictBackoff() { return conflictBackoff; }
        public void setConflictBackoff(Duration conflictBackoff) { this.conflictBackoff = conflictBackoff; }

        public Duration getPollInterval() { return pollInterval; }
        public void setPollInterval(Duration pollInterval) { this.pollInterval = pollInterval; }

        public long getEstimateMessagesPerHour() { return estimateMessagesPerHour; }
        public void setEstimateMessagesPerHour(long estimateMessagesPerHour) {
            this.estimateMessagesPerHour = Math.max(1, estimateMessagesPerHour);
        }

        public long getFlushRows() { return flushRows; }
        public void setFlushRows(long flushRows) { this.flushRows = flushRows; }
    }

    public static class Replay {
        /**
         * When {@code false}, the {@code /cassettes/**} REST endpoints are not registered
         * on this instance, making it a pure write-only node.
         *
         * <p>Defaults to {@code true}.  On dedicated write-only nodes set this to
         * {@code false} (or use {@code joxette.roles: [recorder, entity-router]} which
         * implicitly excludes replay).  The {@code replay} role in {@code joxette.roles}
         * and this flag are independent — both must allow replay for the endpoints to
         * be active.
         */
        private boolean enabled = true;

        /**
         * Maximum number of scheduled replays that may be pending or actively streaming
         * at any one time. Attempts to schedule beyond this limit return HTTP 429.
         */
        private int maxScheduled = 50;

        /**
         * Maximum number of steps allowed in a user-supplied transform pipeline.
         * Requests with more steps return HTTP 400.
         */
        private int maxTransformSteps = 50;

        /**
         * Cap on NDJSON replay streams ({@code StreamingResponseBody}). {@code 0} (default)
         * means none: a stream runs until it finishes or the client disconnects. Replaces
         * {@code spring.mvc.async.request-timeout} and the container default (Tomcat: 30 s)
         * for these streams. A stream cut by it ends, best effort, with an {@code _error}
         * frame ({@code ERR_STREAM_INTERRUPTED}). Applies to every {@code Callable} /
         * {@code WebAsyncTask} handler; SSE streams have no timeout.
         *
         * <p>Measured from the start of the request's async handling, so the wait of a
         * scheduled NDJSON replay ({@code start_at} / {@code start_delay_ms}) counts
         * toward it: a delay longer than the timeout ends the stream with
         * {@code ERR_STREAM_INTERRUPTED} before any record, and the scheduled replay is
         * marked failed.
         */
        private Duration streamTimeout = Duration.ZERO;

        private Follow follow = new Follow();

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public int getMaxScheduled() { return maxScheduled; }
        public void setMaxScheduled(int maxScheduled) { this.maxScheduled = maxScheduled; }

        public int getMaxTransformSteps() { return maxTransformSteps; }
        public void setMaxTransformSteps(int maxTransformSteps) { this.maxTransformSteps = maxTransformSteps; }

        public Duration getStreamTimeout() { return streamTimeout; }
        public void setStreamTimeout(Duration streamTimeout) { this.streamTimeout = streamTimeout; }

        public Follow getFollow() { return follow; }
        public void setFollow(Follow follow) { this.follow = follow; }

        /**
         * Tunables for the {@code follow=true} streaming replay mode.
         *
         * <p>The follow bus registers per-stream subscriptions that buffer newly-committed
         * records into a bounded in-memory queue.  These limits protect the service from
         * unbounded memory growth when a client consumes slower than writes are committing.
         */
        public static class Follow {
            /**
             * Bounded queue capacity for each follow subscription.  A subscription whose
             * queue fills up is marked overflowed and its stream is terminated by Task B.
             */
            private int bufferCapacity = 1024;

            /**
             * Maximum number of concurrent follow subscriptions across the service.
             * New follow requests beyond this limit are rejected with HTTP 503.
             */
            private int maxSubscriptions = 64;

            /**
             * Heartbeat cadence (in seconds) for idle follow streams, used by Task B
             * to keep proxies from closing long-lived SSE/NDJSON connections.
             */
            private int heartbeatSeconds = 15;

            public int getBufferCapacity() { return bufferCapacity; }
            public void setBufferCapacity(int bufferCapacity) { this.bufferCapacity = bufferCapacity; }

            public int getMaxSubscriptions() { return maxSubscriptions; }
            public void setMaxSubscriptions(int maxSubscriptions) { this.maxSubscriptions = maxSubscriptions; }

            public int getHeartbeatSeconds() { return heartbeatSeconds; }
            public void setHeartbeatSeconds(int heartbeatSeconds) { this.heartbeatSeconds = heartbeatSeconds; }
        }
    }

    // -----------------------------------------------------------------------
    // Bootstrap seed config (only applied on first start when tables are empty)
    // -----------------------------------------------------------------------

    public static class Bootstrap {
        private List<TopicEntry> topics = new ArrayList<>();
        private List<EntityEntry> entities = new ArrayList<>();

        public static class TopicEntry {
            private String topic;
            /** "general", "entity_only", or "both" */
            private String mode = "general";
            /** "earliest" | "latest" (default) | ISO-8601 timestamp */
            private String startFrom = "latest";

            public String getTopic() { return topic; }
            public void setTopic(String topic) { this.topic = topic; }

            public String getMode() { return mode; }
            public void setMode(String mode) { this.mode = mode; }

            public String getStartFrom() { return startFrom; }
            public void setStartFrom(String startFrom) { this.startFrom = startFrom; }

            /** Metadata index fields seeded for this topic while it has none (YAML key {@code indexed-fields}). */
            private List<IndexedFieldEntry> indexedFields = new ArrayList<>();

            public static class IndexedFieldEntry {
                private String name;
                /** value | header | key */
                private String source = "value";
                /** value: $.a.b[0] path; header: header key; key: unset */
                private String expression;
                /** string | long | double | boolean | timestamp */
                private String type = "string";

                public String getName() { return name; }
                public void setName(String name) { this.name = name; }
                public String getSource() { return source; }
                public void setSource(String source) { this.source = source; }
                public String getExpression() { return expression; }
                public void setExpression(String expression) { this.expression = expression; }
                public String getType() { return type; }
                public void setType(String type) { this.type = type; }
            }

            public List<IndexedFieldEntry> getIndexedFields() { return indexedFields; }
            public void setIndexedFields(List<IndexedFieldEntry> indexedFields) {
                this.indexedFields = indexedFields == null ? new ArrayList<>() : indexedFields;
            }
        }

        public static class EntityEntry {
            private String type;
            private int buckets = 256;
            private List<SourceMapping> sources = new ArrayList<>();

            /**
             * One source-topic mapping for an entity type.
             *
             * <p>A single topic can carry many different message variants that all refer
             * to the same logical entity (e.g. a "fixture" entity can appear as
             * {@code marketSet}, {@code resultSet}, {@code coverage}, etc.).  Each variant
             * is expressed as a {@link Matcher} under this mapping.  The router tries every
             * matcher in declaration order and routes on the first one that yields an ID.
             */
            public static class SourceMapping {
                private String topic;
                /**
                 * Whether messages from this topic are written only to the entity cassette
                 * ({@code "entity_only"}, default) or to both the entity and general cassettes
                 * ({@code "both"}).
                 */
                private String mode = "entity_only";
                /** One or more message-variant matchers.  At least one is required. */
                private List<Matcher> matchers = new ArrayList<>();

                /**
                 * Describes how to recognise one message variant and extract the entity ID.
                 *
                 * <p>{@code messageType} is a logical label stored in the {@code message_type}
                 * column of the entity cassette so that consumers can distinguish variants
                 * (e.g. {@code "marketSet"} vs {@code "resultSet"}).
                 */
                public static class Matcher {
                    /**
                     * Optional label stored in the entity row's {@code message_type}; absent = the general row's
                     * label. The list order is the evaluation order.
                     */
                    private String messageType;
                    /** "key", "value", or "header" */
                    private String source = "value";
                    /** JSONPath expression (for value source) or header name (for header source). */
                    private String expression;

                    public String getMessageType() { return messageType; }
                    public void setMessageType(String messageType) { this.messageType = messageType; }

                    public String getSource() { return source; }
                    public void setSource(String source) { this.source = source; }

                    public String getExpression() { return expression; }
                    public void setExpression(String expression) { this.expression = expression; }
                }

                public String getTopic() { return topic; }
                public void setTopic(String topic) { this.topic = topic; }

                public String getMode() { return mode; }
                public void setMode(String mode) { this.mode = mode; }

                public List<Matcher> getMatchers() { return matchers; }
                public void setMatchers(List<Matcher> matchers) { this.matchers = matchers; }
            }

            public String getType() { return type; }
            public void setType(String type) { this.type = type; }

            public int getBuckets() { return buckets; }
            public void setBuckets(int buckets) { this.buckets = buckets; }

            public List<SourceMapping> getSources() { return sources; }
            public void setSources(List<SourceMapping> sources) { this.sources = sources; }
        }

        public List<TopicEntry> getTopics() { return topics; }
        public void setTopics(List<TopicEntry> topics) { this.topics = topics; }

        public List<EntityEntry> getEntities() { return entities; }
        public void setEntities(List<EntityEntry> entities) { this.entities = entities; }
    }

    // -----------------------------------------------------------------------
    // S3 / object-storage credentials (DuckDB httpfs / DuckLake DATA_PATH)
    // -----------------------------------------------------------------------

    /**
     * S3-compatible object storage credentials and endpoint override.
     *
     * <p>When {@code endpoint} is set DuckDB's S3 secret is configured with
     * {@code USE_SSL false} and {@code URL_STYLE path} so it works with
     * local S3-compatible servers (RustFS, MinIO, etc.).
     * Leave all fields blank in production and rely on the standard AWS credential
     * chain (instance profile, env vars, ~/.aws/credentials).
     */
    public static class S3 {
        /** Override the S3 endpoint, e.g. {@code http://localhost:9000}. Leave blank for real AWS. */
        private String endpoint = "";
        /** S3 access key / access key ID. */
        private String accessKey = "";
        /** S3 secret key. */
        private String secretKey = "";
        /** AWS region passed to DuckDB. */
        private String region = "us-east-1";

        public String getEndpoint() { return endpoint; }
        public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

        public String getAccessKey() { return accessKey; }
        public void setAccessKey(String accessKey) { this.accessKey = accessKey; }

        public String getSecretKey() { return secretKey; }
        public void setSecretKey(String secretKey) { this.secretKey = secretKey; }

        public String getRegion() { return region; }
        public void setRegion(String region) { this.region = region; }

        /** Returns {@code true} when an explicit endpoint override is configured. */
        public boolean hasEndpoint() { return endpoint != null && !endpoint.isBlank(); }
    }

    // -----------------------------------------------------------------------
    // Object store (S3-compatible) for snapshot export via AWS SDK
    // -----------------------------------------------------------------------

    public static class ObjectStore {
        /** Override the S3 endpoint URL (e.g. for MinIO or LocalStack). Null uses AWS default. */
        private String endpointUrl;
        /** AWS access key ID. Null falls back to the default credential provider chain. */
        private String accessKey;
        /** AWS secret access key. Null falls back to the default credential provider chain. */
        private String secretKey;
        /** AWS region. */
        private String region = "us-east-1";
        /** Bucket where snapshot exports are uploaded. */
        private String bucket;
        /** Key prefix prepended to every uploaded object (no trailing slash needed). */
        private String prefix = "snapshots";
        /** Use path-style S3 URLs. Required for MinIO and LocalStack. */
        private boolean forcePathStyle = false;

        public String getEndpointUrl() { return endpointUrl; }
        public void setEndpointUrl(String endpointUrl) { this.endpointUrl = endpointUrl; }

        public String getAccessKey() { return accessKey; }
        public void setAccessKey(String accessKey) { this.accessKey = accessKey; }

        public String getSecretKey() { return secretKey; }
        public void setSecretKey(String secretKey) { this.secretKey = secretKey; }

        public String getRegion() { return region; }
        public void setRegion(String region) { this.region = region; }

        public String getBucket() { return bucket; }
        public void setBucket(String bucket) { this.bucket = bucket; }

        public String getPrefix() { return prefix; }
        public void setPrefix(String prefix) { this.prefix = prefix; }

        public boolean isForcePathStyle() { return forcePathStyle; }
        public void setForcePathStyle(boolean forcePathStyle) { this.forcePathStyle = forcePathStyle; }
    }

    // -----------------------------------------------------------------------
    // Storage console: optional deep-link into a storage UI (RustFS/MinIO-style)
    // -----------------------------------------------------------------------

    public static class StorageConsole {
        /**
         * URL template for deep-linking into a storage console's file browser,
         * e.g. "http://localhost:9001/rustfs/console/browser/?bucket={bucket}&key={prefix}"
         * (RustFS/MinIO-style). {bucket} and {prefix} are substituted per request
         * ({prefix} URL-encoded, including its slashes). Unset by default — when
         * null or blank, entity stats responses omit the console link and the UI
         * shows the raw s3:// path instead.
         */
        private String urlTemplate;

        public String getUrlTemplate() { return urlTemplate; }
        public void setUrlTemplate(String urlTemplate) { this.urlTemplate = urlTemplate; }
    }

    // -----------------------------------------------------------------------
    // Security: API-key auth (mutating endpoints) and cursor signing
    // -----------------------------------------------------------------------

    /** GDPR erasure requests ({@code DELETE /cassettes/entities/{type}/{id}}). */
    public static class Erasure {
        /**
         * The longest one erasure request waits for its lake work on the write channel's drain (queue wait included,
         * whole request). Then it answers 503 {@code maintenance-busy} / {@code erasure-running} with
         * {@code Retry-After}, and the UI repeats it. Keep it below the idle timeout of any proxy in front (often 60 s).
         */
        private Duration requestWait = Duration.ofSeconds(45);

        public Duration getRequestWait() { return requestWait; }
        public void setRequestWait(Duration requestWait) { this.requestWait = requestWait; }
    }

    public static class Security {
        /**
         * Shared-secret API key required via the {@code X-API-Key} header on every
         * mutating request (POST/PUT/DELETE/PATCH). GET/HEAD requests are always
         * unauthenticated. Leave blank to disable authentication entirely (default) —
         * a WARN is logged at startup when blank so this is not left unset outside
         * local development.
         */
        private String apiKey = "";

        /**
         * HMAC-SHA256 secret used to sign replay cursors ({@code nextCursor} values).
         * Leave blank to generate a random per-process key at startup (default) — cursors
         * will not survive a restart in that case, and a WARN is logged. Set explicitly for
         * any deployment where cursors must survive a restart or where multiple instances
         * must accept each other's cursors.
         */
        private String cursorSigningKey = "";

        public String getApiKey() { return apiKey; }
        public void setApiKey(String apiKey) { this.apiKey = apiKey; }

        public String getCursorSigningKey() { return cursorSigningKey; }
        public void setCursorSigningKey(String cursorSigningKey) { this.cursorSigningKey = cursorSigningKey; }

        /**
         * Current erasure-ledger key, {@code <keyId>:<base64 secret>} (key id {@code [a-z0-9-]{1,32}}, secret ≥ 32 bytes).
         * Blank: digests use a fixed derived key (guessable; a startup WARN says so). Erasures are never blocked.
         */
        private String erasureLedgerKey = "";

        /** Retired ledger keys in the same form; keep each one while rows with its key id exist. */
        private java.util.List<String> erasureLedgerPreviousKeys = new java.util.ArrayList<>();

        public String getErasureLedgerKey() { return erasureLedgerKey; }
        public void setErasureLedgerKey(String erasureLedgerKey) { this.erasureLedgerKey = erasureLedgerKey; }

        public java.util.List<String> getErasureLedgerPreviousKeys() { return erasureLedgerPreviousKeys; }
        public void setErasureLedgerPreviousKeys(java.util.List<String> keys) { this.erasureLedgerPreviousKeys = keys; }
    }

    // -----------------------------------------------------------------------
    // Telemetry (OpenTelemetry export and the read side over Quack)
    // -----------------------------------------------------------------------

    public static class Telemetry {
        private Otlp otlp = new Otlp();
        private Query query = new Query();

        public Otlp getOtlp() { return otlp; }
        public void setOtlp(Otlp otlp) { this.otlp = otlp; }

        public Query getQuery() { return query; }
        public void setQuery(Query query) { this.query = query; }

        /** OTLP export. application.yml also reads these keys through placeholders. */
        public static class Otlp {
            /** Export traces and metrics over OTLP/HTTP. */
            private boolean enabled = false;
            /** Collector base URL; /v1/traces, /v1/metrics and /v1/logs are appended. */
            private String endpoint = "http://localhost:4318";
            private Logs logs = new Logs();

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public String getEndpoint() { return endpoint; }
            public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

            public Logs getLogs() { return logs; }
            public void setLogs(Logs logs) { this.logs = logs; }

            public static class Logs {
                /** Also export WARN+ / traced log records over OTLP. */
                private boolean enabled = false;

                public boolean isEnabled() { return enabled; }
                public void setEnabled(boolean enabled) { this.enabled = enabled; }
            }
        }

        /** Read side: Joxette queries joxette-telemetry over Quack from its own in-memory DuckDB. */
        public static class Query {
            /** Off: every /v1/telemetry endpoint answers 503 and every telemetry stream sends `unavailable`. */
            private boolean enabled = false;
            /** Quack {@code host:port} of joxette-telemetry. */
            private String endpoint = "localhost:9494";
            /** Quack query token. An admin credential: keep it in a Secret. */
            private String token = "";
            /** Per-query timeout, attach included. */
            private Duration timeout = Duration.ofSeconds(5);

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public String getEndpoint() { return endpoint; }
            public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

            public String getToken() { return token; }
            public void setToken(String token) { this.token = token; }

            public Duration getTimeout() { return timeout; }
            public void setTimeout(Duration timeout) { this.timeout = timeout; }
        }
    }

    // -----------------------------------------------------------------------
    // Metadata index (docs/metadata-index.md)
    // -----------------------------------------------------------------------

    public static class Index {
        /** Which later matchers are evaluated after the winner to detect conflicting ids. */
        public enum ConflictCheck { ALL, SAMPLED, OFF }

        /** Writers fill the cassette {@code metadata} column. Off: metadata stays NULL (release A behaviour). */
        private boolean enabled = false;
        /**
         * Stream timeline readers use the stored index (on by default; needs {@link #enabled} for anything to be
         * indexed). Density and values split on the flat {@code ix_stamp} column; events use it for attribution only,
         * and not with an {@code only} filter. The routing check passed the gate (docs/benchmarks/2026-12-11-index-read-cost.md
         * "Routing check"). {@code false}: every read decodes as before.
         */
        private boolean readEnabled = true;
        private ConflictCheck conflictCheck = ConflictCheck.ALL;
        /**
         * The sampled cadence: messages whose {@code offset % n == 0}. With {@code sampled} every later matcher runs only
         * on it; with {@code all} only expensive later value matchers (deep scans, filters, functions) do.
         */
        private int conflictSampleEvery = 64;
        /** At most one conflict WARN per (entity type, topic) per interval. */
        private Duration conflictWarnInterval = Duration.ofSeconds(60);
        /** Indexed fields per topic (at most 32). */
        private int maxFieldsPerTopic = 16;
        /** Entity types + indexed fields per topic. */
        private int maxMembers = 32;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public boolean isReadEnabled() { return readEnabled; }
        public void setReadEnabled(boolean readEnabled) { this.readEnabled = readEnabled; }

        public ConflictCheck getConflictCheck() { return conflictCheck; }
        public void setConflictCheck(ConflictCheck conflictCheck) {
            this.conflictCheck = conflictCheck == null ? ConflictCheck.ALL : conflictCheck;
        }

        public int getConflictSampleEvery() { return conflictSampleEvery; }
        public void setConflictSampleEvery(int conflictSampleEvery) {
            if (conflictSampleEvery < 1) {
                throw new IllegalArgumentException("joxette.index.conflict-sample-every must be >= 1, got " + conflictSampleEvery);
            }
            this.conflictSampleEvery = conflictSampleEvery;
        }

        public Duration getConflictWarnInterval() { return conflictWarnInterval; }
        public void setConflictWarnInterval(Duration conflictWarnInterval) {
            this.conflictWarnInterval = conflictWarnInterval == null ? Duration.ofSeconds(60) : conflictWarnInterval;
        }

        public int getMaxFieldsPerTopic() { return maxFieldsPerTopic; }
        public void setMaxFieldsPerTopic(int maxFieldsPerTopic) {
            if (maxFieldsPerTopic < 1 || maxFieldsPerTopic > 32) {
                throw new IllegalArgumentException("joxette.index.max-fields-per-topic must be 1..32, got " + maxFieldsPerTopic);
            }
            this.maxFieldsPerTopic = maxFieldsPerTopic;
        }

        public int getMaxMembers() { return maxMembers; }
        public void setMaxMembers(int maxMembers) {
            if (maxMembers < 1) {
                throw new IllegalArgumentException("joxette.index.max-members must be >= 1, got " + maxMembers);
            }
            this.maxMembers = maxMembers;
        }

        private Preview preview = new Preview();

        public Preview getPreview() { return preview; }
        public void setPreview(Preview preview) { this.preview = preview == null ? new Preview() : preview; }

        /** {@code joxette.index.preview.*}: the matcher editor preview (spec 7.2). */
        public static class Preview {
            /**
             * Message bytes of preview samples kept per node for {@code sampleId} reuse (LRU, 5 min after last use):
             * value, key and header bytes (UTF-8 for key and header keys). Budget about twice this in heap for Java
             * object overhead. Must be positive: there is no "disabled" value (a sample larger than the cap still
             * answers its own request and is the first evicted by the next one).
             */
            private org.springframework.util.unit.DataSize sampleCacheBytes = org.springframework.util.unit.DataSize.ofMegabytes(256);

            public org.springframework.util.unit.DataSize getSampleCacheBytes() { return sampleCacheBytes; }
            public void setSampleCacheBytes(org.springframework.util.unit.DataSize sampleCacheBytes) {
                if (sampleCacheBytes != null && sampleCacheBytes.toBytes() <= 0) {
                    throw new IllegalArgumentException("joxette.index.preview.sample-cache-bytes must be > 0, got " + sampleCacheBytes);
                }
                this.sampleCacheBytes = sampleCacheBytes == null ? org.springframework.util.unit.DataSize.ofMegabytes(256) : sampleCacheBytes;
            }
        }
    }

    // -----------------------------------------------------------------------
    // Root getters/setters
    // -----------------------------------------------------------------------

    public Catalog getCatalog() { return catalog; }
    public void setCatalog(Catalog catalog) { this.catalog = catalog; }


    public Compaction getCompaction() { return compaction; }
    public void setCompaction(Compaction compaction) { this.compaction = compaction; }

    public Retention getRetention() { return retention; }
    public void setRetention(Retention retention) { this.retention = retention; }

    public Reconciliation getReconciliation() { return reconciliation; }
    public void setReconciliation(Reconciliation reconciliation) { this.reconciliation = reconciliation; }

    public Kafka getKafka() { return kafka; }
    public void setKafka(Kafka kafka) { this.kafka = kafka; }

    public Recording getRecording() { return recording; }
    public void setRecording(Recording recording) { this.recording = recording; }

    public Threading getThreading() { return threading; }
    public void setThreading(Threading threading) { this.threading = threading; }

    public Replay getReplay() { return replay; }
    public void setReplay(Replay replay) { this.replay = replay; }

    public Bootstrap getBootstrap() { return bootstrap; }
    public void setBootstrap(Bootstrap bootstrap) { this.bootstrap = bootstrap; }

    public S3 getS3() { return s3; }
    public void setS3(S3 s3) { this.s3 = s3; }

    public ObjectStore getObjectStore() { return objectStore; }
    public void setObjectStore(ObjectStore objectStore) { this.objectStore = objectStore; }

    public StorageConsole getStorageConsole() { return storageConsole; }
    public void setStorageConsole(StorageConsole storageConsole) { this.storageConsole = storageConsole; }

    public Erasure getErasure() { return erasure; }
    public void setErasure(Erasure erasure) { this.erasure = erasure; }
    public Security getSecurity() { return security; }
    public void setSecurity(Security security) { this.security = security; }

    public Clustering getClustering() { return clustering; }
    public void setClustering(Clustering clustering) { this.clustering = clustering; }

    public List<String> getRoles() { return roles; }
    public void setRoles(List<String> roles) { this.roles = roles == null ? new ArrayList<>() : new ArrayList<>(roles); }

    /** Effective roles: {@link #getRoles()} normalised, with unset/empty/{@code all} expanded. */
    public java.util.Set<String> effectiveRoles() { return NodeRoles.effective(roles); }

    /** True when this node has {@code role} (directly or through {@code all}/unset). */
    public boolean hasRole(String role) { return effectiveRoles().contains(role); }

    /**
     * True when this node runs the scheduled compaction/retention jobs:
     * {@code joxette.compaction.enabled} and the {@code compaction} role.
     */
    public boolean compactionScheduled() {
        return compaction.isEnabled() && hasRole(NodeRoles.COMPACTION);
    }

    /**
     * Whether the compaction cron's next fire time is meaningful from this node: in
     * pekko-management mode it runs on whichever member hosts the singleton; in catalog mode only
     * where {@link #compactionScheduled()}.
     */
    public boolean compactionCronVisibleHere() {
        return (clustering != null && clustering.getMode() == ClusteringMode.PEKKO_MANAGEMENT)
                || compactionScheduled();
    }

    /** Stream timeline options ({@code joxette.timeline.*}). */
    public static class Timeline {
        /**
         * Adds a {@code Server-Timing: wait, query, build, serialize} header to the JSON timeline responses (density, events,
         * values, range, fields, header-keys), for reading the server/transport split in browser devtools. Default off.
         */
        private boolean serverTiming = false;

        public boolean isServerTiming() { return serverTiming; }
        public void setServerTiming(boolean serverTiming) { this.serverTiming = serverTiming; }
    }

    /** SOL stream editor options ({@code joxette.sol.*}). */
    public static class Sol {
        /**
         * How long a loaded SOL preview page (and entity total) is reused, from when it was loaded. Within it the
         * preview doesn't see newly recorded data; erasures, truncates, entity-type deletes and retention runs of this
         * process drop the type's entries at once. Default 60 s.
         */
        private Duration previewCacheMaxAge = Duration.ofSeconds(60);
        /**
         * Upper bound of the preview page cache (estimated heap); the effective bound is the smaller of this and 10 % of
         * the JVM's max heap. Default 256 MB.
         */
        private DataSize previewCacheMaxBytes = DataSize.ofMegabytes(256);
        /**
         * Most data files the editor's field hints read, the most recently recorded ones; {@code 0} = no limit. Embedded
         * catalog only. Default 1000.
         */
        private int hintsMaxFiles = 1000;

        public Duration getPreviewCacheMaxAge() { return previewCacheMaxAge; }
        public void setPreviewCacheMaxAge(Duration previewCacheMaxAge) { this.previewCacheMaxAge = previewCacheMaxAge; }
        public DataSize getPreviewCacheMaxBytes() { return previewCacheMaxBytes; }
        public void setPreviewCacheMaxBytes(DataSize previewCacheMaxBytes) { this.previewCacheMaxBytes = previewCacheMaxBytes; }
        public int getHintsMaxFiles() { return hintsMaxFiles; }
        public void setHintsMaxFiles(int hintsMaxFiles) {
            if (hintsMaxFiles < 0) throw new IllegalArgumentException("joxette.sol.hints-max-files must be >= 0 (0 = no limit), got " + hintsMaxFiles);
            this.hintsMaxFiles = hintsMaxFiles;
        }
    }

    public Sol getSol() { return sol; }
    public void setSol(Sol sol) { this.sol = sol == null ? new Sol() : sol; }

    public Telemetry getTelemetry() { return telemetry; }
    public void setTelemetry(Telemetry telemetry) { this.telemetry = telemetry; }

    public Timeline getTimeline() { return timeline; }
    public void setTimeline(Timeline timeline) { this.timeline = timeline == null ? new Timeline() : timeline; }

    public Index getIndex() { return index; }
    public void setIndex(Index index) { this.index = index == null ? new Index() : index; }

    /** Fails binding on a negative compaction lookback rather than silently treating it as "no limit". */
    private static int requireNonNegativeLookback(int lookbackDays) {
        if (lookbackDays < 0) {
            throw new IllegalArgumentException(
                    "joxette.compaction.*.lookback-days must be >= 0 (0 = no limit), got " + lookbackDays);
        }
        return lookbackDays;
    }
}
