package com.joxette.management;

import com.joxette.cluster.InstanceRegistry;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.RecordingCoordinator;
import jakarta.annotation.PostConstruct;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Lazy;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Liveness and observability endpoints.
 *
 * <pre>
 * GET /health   – liveness probe with consumer lag, catalog size, inlined data size
 * GET /metrics  – Prometheus scrape endpoint (mirrors /actuator/prometheus)
 * </pre>
 */
@Tag(name = "Observability",
     description = "Liveness probe and observability endpoints for monitoring the Joxette recording pipeline.")
@RestController
public class HealthController {

    private static final Logger log = LoggerFactory.getLogger(HealthController.class);

    /**
     * Consumer-lag summary for one active topic.
     *
     * @param totalLag         sum of per-partition lag; {@code -1} if Kafka is unreachable
     * @param lagByPartition   per-partition lag values (empty when totalLag is -1)
     * @param protocol         negotiated Kafka group protocol ({@code consumer} or {@code classic});
     *                         {@code "unknown"} until the first rebalance fires
     * @param partitions       currently assigned partition IDs; empty before the first rebalance
     */
    @Schema(description = "Consumer-lag summary for one active Kafka topic",
            example = "{\"topic\": \"orders\", \"totalLag\": 150, \"lagByPartition\": {\"0\": 80, \"1\": 70}, \"protocol\": \"consumer\", \"partitions\": [0, 1, 2]}")
    public record TopicLag(
            @Schema(description = "Kafka topic name", example = "orders")
            String topic,
            @Schema(description = "Sum of per-partition lag; -1 if Kafka is unreachable", example = "150")
            long totalLag,
            @Schema(description = "Per-partition lag values; empty when totalLag is -1",
                    example = "{\"0\": 80, \"1\": 70}")
            Map<Integer, Long> lagByPartition,
            @Schema(description = "Negotiated Kafka group protocol; 'consumer' for KIP-848, 'classic' for legacy",
                    example = "consumer")
            String protocol,
            @Schema(description = "Currently assigned partition IDs on this instance",
                    example = "[0, 1, 2]")
            List<Integer> partitions) {}

    /**
     * Cluster-level summary derived from the {@code joxette_instances} registry table.
     *
     * @param instanceCount total number of rows in the registry
     * @param alive         rows whose {@code last_heartbeat} is within 90 seconds of now
     * @param stale         rows whose {@code last_heartbeat} is older than 90 seconds
     */
    @Schema(description = "Cluster-level instance count from the joxette_instances registry",
            example = "{\"instanceCount\": 3, \"alive\": 3, \"stale\": 0}")
    public record ClusterSummary(
            @Schema(description = "Total number of registered instances", example = "3")
            int instanceCount,
            @Schema(description = "Instances with a recent heartbeat (within 90 s)", example = "3")
            int alive,
            @Schema(description = "Instances with a stale heartbeat (older than 90 s)", example = "0")
            int stale) {}

    @Schema(description = "Liveness and observability response from GET /health", example = """
            {
              "status": "UP",
              "activeRecorders": ["orders", "payments"],
              "consumerLag": [
                {"topic": "orders", "totalLag": 150, "lagByPartition": {"0": 80, "1": 70}},
                {"topic": "payments", "totalLag": 0, "lagByPartition": {"0": 0}}
              ],
              "catalogSizeBytes": 1073741824,
              "inlinedDataSizeBytes": 52428800,
              "flushedDataSizeBytes": 1073741824,
              "catalogPath": "./data/joxette.ducklake",
              "recordingEnabled": true,
              "compactionEnabled": true,
              "roles": ["compaction", "entity-router", "recorder", "replay"],
              "compactionNodeAvailable": true,
              "instanceId": "myhost:12345",
              "cluster": {"instanceCount": 1, "alive": 1, "stale": 0},
              "index": {"enabled": false, "variantSupported": true, "variantShredding": true},
              "erasureLedger": {"keyConfigured": true, "currentKeyId": "k1", "keyIds": ["k1", "k0", "derived"], "unknownKeyIds": []}
            }""")
    public record HealthStatus(
            @Schema(description = "Liveness status; always 'UP' when the endpoint responds", example = "UP")
            String status,
            @Schema(description = "Sorted list of Kafka topics currently being recorded",
                    example = "[\"orders\", \"payments\"]")
            List<String> activeRecorders,
            @Schema(description = "Consumer lag per active topic; empty when no topics are active")
            List<TopicLag> consumerLag,
            @Schema(description = "Size of the DuckDB catalog file in bytes; -1 if unreadable", example = "1073741824")
            long catalogSizeBytes,
            @Schema(description = "Estimated bytes of data buffered inline in the DuckDB catalog (not yet flushed to Parquet); -1 on error",
                    example = "52428800")
            long inlinedDataSizeBytes,
            @Schema(description = "Bytes of cassette data flushed to Parquet in object storage (S3/GCS/Azure), summed across every general/entity cassette table; -1 on error",
                    example = "1073741824")
            long flushedDataSizeBytes,
            @Schema(description = "Filesystem path to the DuckDB catalog file", example = "./data/joxette.ducklake")
            String catalogPath,
            @Schema(description = "Whether recording (Kafka consumers) is enabled on this node", example = "true")
            boolean recordingEnabled,
            @Schema(description = "Whether scheduled compaction/retention runs on this node: "
                    + "joxette.compaction.enabled and the 'compaction' role", example = "true")
            boolean compactionEnabled,
            @Schema(description = "This node's effective roles (joxette.roles; unset or 'all' = every role), "
                    + "sorted. Only 'compaction' is enforced",
                    example = "[\"compaction\", \"entity-router\", \"recorder\", \"replay\"]")
            List<String> roles,
            @Schema(description = "Cluster-level: whether some node with the 'compaction' role is available. "
                    + "Catalog mode: this node or a live joxette_instances row has the role; pekko-management "
                    + "mode: a reachable, Up cluster member has it. This node's own role is in 'roles'. "
                    + "Informational only, never makes the node unhealthy",
                    example = "true")
            boolean compactionNodeAvailable,
            @Schema(description = "Unique identifier for this instance in hostname:pid format",
                    example = "myhost:12345")
            String instanceId,
            @Schema(description = "Cluster-level instance count derived from joxette_instances registry",
                    example = "{\"instanceCount\": 1, \"alive\": 1, \"stale\": 0}")
            ClusterSummary cluster,
            @Schema(description = "Summary of background tasks managed by BackgroundTaskRegistry")
            BackgroundTasksSummary backgroundTasks,
            @Schema(description = "Metadata index state")
            IndexHealth index,
            @Schema(description = "Erasure ledger key state")
            ErasureLedgerHealth erasureLedger
    ) {
        public HealthStatus(String status, List<String> activeRecorders, List<TopicLag> consumerLag, long catalogSizeBytes,
                            long inlinedDataSizeBytes, long flushedDataSizeBytes, String catalogPath, boolean recordingEnabled,
                            boolean compactionEnabled, List<String> roles, boolean compactionNodeAvailable, String instanceId,
                            ClusterSummary cluster, BackgroundTasksSummary backgroundTasks) {
            this(status, activeRecorders, consumerLag, catalogSizeBytes, inlinedDataSizeBytes, flushedDataSizeBytes,
                    catalogPath, recordingEnabled, compactionEnabled, roles, compactionNodeAvailable, instanceId, cluster,
                    backgroundTasks, null, null);
        }

        public HealthStatus(String status, List<String> activeRecorders, List<TopicLag> consumerLag, long catalogSizeBytes,
                            long inlinedDataSizeBytes, long flushedDataSizeBytes, String catalogPath, boolean recordingEnabled,
                            boolean compactionEnabled, List<String> roles, boolean compactionNodeAvailable, String instanceId,
                            ClusterSummary cluster, BackgroundTasksSummary backgroundTasks, IndexHealth index) {
            this(status, activeRecorders, consumerLag, catalogSizeBytes, inlinedDataSizeBytes, flushedDataSizeBytes,
                    catalogPath, recordingEnabled, compactionEnabled, roles, compactionNodeAvailable, instanceId, cluster,
                    backgroundTasks, index, null);
        }
    }

    @Schema(description = "Metadata index: whether writers fill it and what the startup VARIANT probe found")
    public record IndexHealth(
            @Schema(description = "joxette.index.enabled", example = "false") boolean enabled,
            @Schema(description = "VARIANT round-trips as an object through DuckLake Parquet", example = "true") boolean variantSupported,
            @Schema(description = "Object members shred with per-member stats (row-group skipping)", example = "true")
            boolean variantShredding) {}

    private SchemaManager schemaManager;

    /** Optional so the existing unit tests' constructor stays valid; Spring always provides it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setSchemaManager(SchemaManager schemaManager) {
        this.schemaManager = schemaManager;
    }

    static IndexHealth indexHealth(JoxetteProperties properties, SchemaManager schema) {
        return new IndexHealth(properties.getIndex().isEnabled(),
                schema != null && schema.isVariantSupported(), schema != null && schema.isVariantShredding());
    }

    @Schema(description = "Erasure ledger keys (ids only, never secrets) and ledger key ids no configured key provides")
    public record ErasureLedgerHealth(
            @Schema(description = "joxette.security.erasure-ledger-key is set", example = "true") boolean keyConfigured,
            @Schema(description = "Key id new ledger rows are written with", example = "k1") String currentKeyId,
            @Schema(description = "Every key id checked: current, previous, derived") List<String> keyIds,
            @Schema(description = "Key ids in the ledger no configured key provides: those erasures can't be checked")
            List<String> unknownKeyIds) {}

    private com.joxette.erasure.ErasureLedger erasureLedger;

    /** Optional so the existing unit tests' constructor stays valid; Spring always provides it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setErasureLedger(com.joxette.erasure.ErasureLedger erasureLedger) {
        this.erasureLedger = erasureLedger;
    }

    /** From the ledger's startup scan (cached): {@code /health} runs no query on the never-pruned ledger table. */
    static ErasureLedgerHealth erasureLedgerHealth(com.joxette.erasure.ErasureLedger ledger) {
        if (ledger == null) return null;
        return new ErasureLedgerHealth(ledger.keys().configured(), ledger.keys().current().id(),
                List.copyOf(ledger.keys().keyIds()), List.copyOf(new java.util.TreeSet<>(ledger.unknownKeyIds())));
    }

    public record BackgroundTasksSummary(
            @Schema(description = "Number of background tasks currently running", example = "1")
            int running,
            @Schema(description = "Names of the running tasks, sorted alphabetically",
                    example = "[\"export-abc123\"]")
            List<String> names
    ) {}

    private final RecordingCoordinator   coordinator;
    private final JoxetteProperties      properties;
    private final com.joxette.config.BrokerConnectionFactory brokerConnectionFactory;
    /**
     * Health/metrics connection ({@code DuckDBConfig#healthDuckDbConnection}), not the shared
     * one: every probe here locks only other probes, so a long write elsewhere can't make
     * {@code /health} or a Prometheus scrape time out.
     */
    private final Connection             duckDB;
    private final PrometheusMeterRegistry metricsRegistry;
    private final InstanceRegistry       instanceRegistry;
    private final BackgroundTaskRegistry taskRegistry;
    private final com.joxette.cluster.CompactionNodeAvailability compactionAvailability;

    /**
     * Cached consumer lag result — refreshed at most once every 15 seconds
     * via a short-lived AdminClient that is created, used, and immediately closed.
     * No persistent AdminClient thread → no reconnect storm when Kafka is down.
     */
    private final AtomicReference<List<TopicLag>> lagCache = new AtomicReference<>(List.of());
    /** Epoch-ms timestamp of the last successful lag query. */
    private final AtomicLong lagCacheTime = new AtomicLong(0);
    private static final long LAG_CACHE_TTL_MS = 15_000;

    /**
     * Per-topic holders for the committed-lag Prometheus gauge.
     * Populated after each successful AdminClient refresh; lazily created on first use.
     */
    private final Map<String, AtomicLong> committedLagHolders = new ConcurrentHashMap<>();

    private final JoxetteMetrics joxetteMetrics;

    public HealthController(
            @Lazy RecordingCoordinator coordinator,
            JoxetteProperties properties,
            com.joxette.config.BrokerConnectionFactory brokerConnectionFactory,
            @org.springframework.beans.factory.annotation.Qualifier("healthDuckDbConnection") Connection duckDB,
            PrometheusMeterRegistry metricsRegistry,
            InstanceRegistry instanceRegistry,
            BackgroundTaskRegistry taskRegistry,
            JoxetteMetrics joxetteMetrics,
            com.joxette.cluster.CompactionNodeAvailability compactionAvailability) {
        this.coordinator              = coordinator;
        this.properties               = properties;
        this.brokerConnectionFactory  = brokerConnectionFactory;
        this.duckDB                   = duckDB;
        this.metricsRegistry          = metricsRegistry;
        this.instanceRegistry         = instanceRegistry;
        this.taskRegistry             = taskRegistry;
        this.joxetteMetrics           = joxetteMetrics;
        this.compactionAvailability   = compactionAvailability;
    }

    @PostConstruct
    void registerCatalogGauges() {
        joxetteMetrics.registerCatalogSizeGauge(this::catalogSizeBytes);
        joxetteMetrics.registerInlinedDataGauge(this::inlinedDataSizeBytes);
        joxetteMetrics.registerFlushedDataGauge(this::flushedDataSizeBytes);
        registerDuckDbMemoryGauges();
        joxetteMetrics.registerProcessRssGauge(this::processRssBytes);
    }

    /**
     * Returns the resident set size (RSS) of this process in bytes by running
     * {@code ps -o rss= -p <pid>}. Works on macOS and Linux.
     * Returns -1 on failure.
     */
    private long processRssBytes() {
        try {
            long pid = ProcessHandle.current().pid();
            Process ps = new ProcessBuilder("ps", "-o", "rss=", "-p", String.valueOf(pid))
                    .redirectErrorStream(true)
                    .start();
            String out = new String(ps.getInputStream().readAllBytes()).trim();
            ps.waitFor();
            if (out.isBlank()) return -1;
            return Long.parseLong(out.trim()) * 1024L; // ps reports kB
        } catch (Exception e) {
            log.debug("processRssBytes() failed: {}", e.getMessage());
            return -1;
        }
    }

    private void registerDuckDbMemoryGauges() {
        // Discover the full set of tags by running duckdb_memory() once at startup,
        // then register one gauge per tag (supplier re-queries on every scrape).
        Set<String> tags = new LinkedHashSet<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT tag FROM duckdb_memory()")) {
                while (rs.next()) tags.add(rs.getString("tag"));
            } catch (SQLException e) {
                log.warn("Could not discover duckdb_memory() tags at startup: {}", e.getMessage());
                return;
            }
        }
        if (tags.isEmpty()) return;

        joxetteMetrics.registerDuckDbMemoryGauges(this::duckDbMemoryByTag, tags);
        log.info("Registered duckdb_memory gauges for {} tag(s): {}", tags.size(), tags);
    }

    private Map<String, Long> duckDbMemoryByTag() {
        Map<String, Long> result = new LinkedHashMap<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT tag, memory_usage_bytes FROM duckdb_memory()")) {
                while (rs.next()) {
                    result.put(rs.getString("tag"), rs.getLong("memory_usage_bytes"));
                }
            } catch (SQLException e) {
                log.debug("duckdb_memory() query failed during scrape: {}", e.getMessage());
            }
        }
        return result;
    }

    @Operation(
        operationId = "getHealth",
        summary = "Liveness probe",
        description = "Returns the liveness status of the Joxette service along with observability metrics: " +
                      "active recorder topics, per-topic Kafka consumer lag, catalog file size, and the amount " +
                      "of data buffered inline in the DuckDB catalog that has not yet been flushed to Parquet."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Service is alive",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = HealthStatus.class),
                examples = @ExampleObject(name = "healthy", value = """
                    {
                      "status": "UP",
                      "activeRecorders": ["orders", "payments"],
                      "consumerLag": [
                        {"topic": "orders", "totalLag": 150, "lagByPartition": {"0": 80, "1": 70}},
                        {"topic": "payments", "totalLag": 0, "lagByPartition": {"0": 0}}
                      ],
                      "catalogSizeBytes": 1073741824,
                      "inlinedDataSizeBytes": 52428800,
                      "flushedDataSizeBytes": 1073741824,
                      "catalogPath": "./data/joxette.ducklake",
                      "recordingEnabled": true,
                      "compactionEnabled": true,
                      "roles": ["compaction", "entity-router", "recorder", "replay"],
                      "compactionNodeAvailable": true,
                      "index": {"enabled": false, "variantSupported": true, "variantShredding": true}
                    }""")))
    })
    @GetMapping(value = "/health", produces = MediaType.APPLICATION_JSON_VALUE)
    public HealthStatus health() {
        Map<String, com.joxette.recording.RecorderStatus> running = coordinator.listRunning();
        List<String> active    = running.keySet().stream().sorted().toList();
        ClusterSummary cluster = buildClusterSummary();
        List<BackgroundTaskRegistry.TaskHandle> bgTaskList = taskRegistry.getRunningTasks();
        BackgroundTasksSummary bgTasks = new BackgroundTasksSummary(
                bgTaskList.size(),
                bgTaskList.stream().map(BackgroundTaskRegistry.TaskHandle::name).sorted().toList());
        return new HealthStatus(
                "UP",
                active,
                computeConsumerLag(active, running),
                catalogSizeBytes(),
                inlinedDataSizeBytes(),
                flushedDataSizeBytes(),
                properties.getCatalog().getPath(),
                properties.getRecording().isEnabled(),
                properties.compactionScheduled(),
                List.copyOf(properties.effectiveRoles()),
                compactionAvailability.available(),
                instanceRegistry.getInstanceId(),
                cluster,
                bgTasks,
                indexHealth(properties, schemaManager),
                erasureLedgerHealth(erasureLedger));
    }

    /** Reads the instance registry and computes alive/stale counts. */
    private ClusterSummary buildClusterSummary() {
        var instances = instanceRegistry.listAll();
        long alive = instances.stream().filter(r -> "alive".equals(r.status())).count();
        return new ClusterSummary(instances.size(), (int) alive, instances.size() - (int) alive);
    }

    @GetMapping(value = "/metrics", produces = MediaType.TEXT_PLAIN_VALUE)
    public String metrics() {
        return metricsRegistry.scrape();
    }

    // -------------------------------------------------------------------------
    // Consumer lag
    // -------------------------------------------------------------------------

    /**
     * Returns consumer lag for all active topics, enriched with protocol and
     * partition assignment from live {@link com.joxette.recording.RecorderStatus} snapshots.
     *
     * <p>Uses a 15-second result cache. When the cache is stale, opens a
     * short-lived {@link AdminClient}, queries all topics, then closes it
     * immediately. There is no persistent AdminClient background thread — the
     * source of the reconnect storm when Kafka is down.
     */
    private List<TopicLag> computeConsumerLag(
            List<String> topics,
            Map<String, com.joxette.recording.RecorderStatus> running) {
        if (topics.isEmpty()) return List.of();
        long now = System.currentTimeMillis();
        if (now - lagCacheTime.get() < LAG_CACHE_TTL_MS) {
            return lagCache.get();
        }
        List<TopicLag> result = new ArrayList<>();
        AdminClient client = brokerConnectionFactory.adminClient(
                com.joxette.management.BrokerConfig.DEFAULT_BROKER_ID);
        try {
            for (String topic : topics) {
                result.add(lagForTopic(client, topic, running.get(topic)));
            }
        } catch (Exception e) {
            // Kafka unreachable — return cached (possibly empty) values
            return lagCache.get();
        } finally {
            // Bounded close: default AdminClient.close() blocks indefinitely waiting for
            // in-flight requests; cap at 3 s so a down broker can't stall the health endpoint.
            client.close(java.time.Duration.ofSeconds(3));
        }
        lagCache.set(List.copyOf(result));
        lagCacheTime.set(now);
        updateCommittedLagGauges(result);
        return result;
    }

    private void updateCommittedLagGauges(List<TopicLag> lags) {
        for (TopicLag tl : lags) {
            if (tl.totalLag() < 0) continue;
            committedLagHolders
                    .computeIfAbsent(tl.topic(), t -> {
                        AtomicLong holder = new AtomicLong(0);
                        joxetteMetrics.registerCommittedLagGauge(t, holder);
                        return holder;
                    })
                    .set(tl.totalLag());
        }
    }

    private TopicLag lagForTopic(AdminClient client, String topic,
            com.joxette.recording.RecorderStatus status) {
        String protocol   = status != null ? status.protocol()           : "unknown";
        List<Integer> pts = status != null
                ? status.assignedPartitions().stream().sorted().toList()
                : List.of();

        String groupId = properties.getKafka().getConsumerGroup() + "-" + topic;
        try {
            var committed = client
                    .listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            if (committed.isEmpty()) {
                return new TopicLag(topic, -1, Map.of(), protocol, pts);
            }
            Map<TopicPartition, OffsetSpec> offsetRequest = new LinkedHashMap<>();
            for (TopicPartition tp : committed.keySet()) {
                offsetRequest.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = client
                    .listOffsets(offsetRequest)
                    .all()
                    .get(5, TimeUnit.SECONDS);

            Map<Integer, Long> lagByPartition = new TreeMap<>();
            long total = 0;
            for (var entry : committed.entrySet()) {
                TopicPartition tp = entry.getKey();
                long end = endOffsets.getOrDefault(tp,
                        new ListOffsetsResult.ListOffsetsResultInfo(-1, -1, Optional.empty())).offset();
                long lag = (end < 0) ? -1 : Math.max(0, end - entry.getValue().offset());
                lagByPartition.put(tp.partition(), lag);
                if (lag >= 0) total += lag;
            }
            return new TopicLag(topic, total, lagByPartition, protocol, pts);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new TopicLag(topic, -1, Map.of(), protocol, pts);
        } catch (ExecutionException | TimeoutException e) {
            return new TopicLag(topic, -1, Map.of(), protocol, pts);
        }
    }

    // -------------------------------------------------------------------------
    // Storage sizes
    // -------------------------------------------------------------------------

    private long catalogSizeBytes() {
        try {
            return Files.size(Path.of(properties.getCatalog().getPath()));
        } catch (IOException e) {
            return -1;
        }
    }

    /**
     * Returns the sum of DuckDB's estimated table sizes across the {@code lake}
     * catalog's {@code main} schema (i.e. {@code lake.main.*} cassette tables).
     * This approximates the amount of data stored inline in the DuckDB
     * catalog file (i.e. not yet flushed to object storage as Parquet files).
     *
     * <p>{@code duckdb_tables()} is a catalog introspection function that reads
     * stored statistics — it does not scan data and completes in sub-millisecond
     * time regardless of how much data is inlined.
     */
    private long inlinedDataSizeBytes() {
        synchronized (duckDB) {
            try {
                try (Statement st = duckDB.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT COALESCE(SUM(estimated_size), 0) AS total " +
                             "FROM duckdb_tables() WHERE database_name = '" + com.joxette.db.DuckLakeManager.CATALOG_NAME + "' " +
                             "AND schema_name = 'main'")) {
                    return rs.next() ? rs.getLong("total") : 0;
                }
            } catch (SQLException e) {
                // Swallowing the error is fine (the field is reported as -1), leaving the
                // connection dirty is not: a failure here must not become the next caller's
                // "Current transaction is aborted".
                com.joxette.db.DuckDbSession.rollbackQuietly(duckDB, "health: inlinedDataSizeBytes");
                return -1;
            }
        }
    }

    /**
     * Returns the sum of {@code ducklake_list_files}'s {@code data_file_size_bytes}
     * across every {@code lake.main.general_*}/{@code entity_*} cassette table —
     * i.e. bytes actually flushed to Parquet in object storage, as opposed to
     * {@link #inlinedDataSizeBytes()}'s not-yet-flushed catalog-buffered portion.
     *
     * <p>Reads DuckLake's file manifest via a table function rather than stored
     * {@code duckdb_tables()} statistics.
     */
    private long flushedDataSizeBytes() {
        try {
            java.util.List<String> tables = com.joxette.db.SchemaManager.listCassetteTableNames(duckDB);
            long total = 0;
            for (String table : tables) {
                synchronized (duckDB) {
                    try (PreparedStatement ps = duckDB.prepareStatement(
                            "SELECT COALESCE(SUM(data_file_size_bytes), 0) FROM ducklake_list_files('lake', ?)")) {
                        ps.setString(1, table);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (rs.next()) total += rs.getLong(1);
                        }
                    }
                }
            }
            return total;
        } catch (SQLException e) {
            com.joxette.db.DuckDbSession.rollbackQuietly(duckDB, "health: flushedDataSizeBytes");
            return -1;
        }
    }
}
