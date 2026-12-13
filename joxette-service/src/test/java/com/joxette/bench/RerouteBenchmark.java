package com.joxette.bench;

import com.joxette.bench.data.FixtureIndex;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.lake.LakeBuilder;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.CompactionRun;
import com.joxette.compaction.CompactionService;
import com.joxette.compaction.ThresholdCompactionTrigger;
import com.joxette.compaction.TriggerSource;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.DuckDbSession;
import com.joxette.db.SchemaManager;
import com.joxette.erasure.ErasureLedger;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.recording.InFlightBatches;
import com.joxette.recording.RecorderAccess;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.recording.TopicRecorder;
import com.joxette.recording.WriteBatch;
import com.joxette.recording.WriteResult;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.HeadersHelper;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.RouteDecision;
import com.joxette.reroute.BenchRerouteAccess;
import com.joxette.reroute.ChunkApply;
import com.joxette.reroute.KnownEntityDeltas;
import com.joxette.reroute.LocalRerouteRunner;
import com.joxette.reroute.ReroutePlanner;
import com.joxette.reroute.RerouteCounts;
import com.joxette.reroute.RerouteJob;
import com.joxette.reroute.RerouteJobRepository;
import com.joxette.reroute.RerouteMetrics;
import com.joxette.reroute.RerouteProgress;
import com.joxette.reroute.RerouteStatus;
import com.joxette.reroute.RulesGate;
import com.joxette.support.DuckDBTestSupport;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A whole-topic re-route job on the W7 tier (delta spec 8 "Benchmark"; plan Task 10), on local disk and on rustfs,
 * with a recorder running.
 *
 * <ul>
 *   <li><b>Data:</b> W7 as the index read benchmark's history mode builds it: {@link SyntheticGenerator} over the
 *       committed shape profile (profiled from the fixture seed), seed 42, {@code bench.rows} (default 1 400 000)
 *       messages over {@code bench.days} (default 7) days ending 2026-12-01. Written with production's writers
 *       ({@code joxette.index.enabled}, the fixture topic's 7 matchers and 2 indexed fields, 256 buckets) in batches of
 *       2 000 with a {@code recorded_at} of kafka_timestamp + 50–499 ms, threshold flushes above 50 000 inlined rows,
 *       a final flush, then one threshold compaction run (flush + {@code ducklake_merge_adjacent_files}, any age) so
 *       the job starts from a merged lake as cron compaction would leave week-old data; {@code known_entities} is
 *       rebuilt from the lake.</li>
 *   <li><b>Rule change (R1 → R2):</b> a new first matcher, label {@code market}, id
 *       {@code $.marketSet.markets.market[0].id}: every marketSet message (about 86 %) changes id, bucket and message
 *       type; the stamp changes, so every row's metadata (general and entity) is rewritten.</li>
 *   <li><b>Recorder:</b> a virtual thread records live messages of the same topic through the production recorder
 *       path ({@code TopicRecorder.buildWriteBatch} + {@code submitWriteBatch}: write channel, then
 *       {@code known_entities}) at {@code bench.liveRate} messages a second (default 20) in batches every
 *       {@code bench.liveBatchMs} (default 250 ms), from a baseline period before the job until its compaction ends.
 *       Kafka itself is not in the loop. A batch's stall is how long its {@code DuckLakeWriteChannel.submit} took.</li>
 *   <li><b>Measured:</b> job phases through the runner's timing seam; each apply's queue wait, task run and per
 *       statement prepare/execute time (a write channel that wraps maintenance tasks); the longest recording stall
 *       overlapping each apply task; entity and general table files before the job, after it (when the post-segment
 *       compaction is requested) and after that compaction (run as production's threshold run, asynchronously).</li>
 *   <li><b>Probe</b> ({@code bench.probe}, default true): afterwards R2 → R1 on an explicit window of
 *       {@code bench.probeHours} (default 48) with {@code pause-max} 60 s and {@code pause-min-gap} 200 ms, so chunks
 *       reach {@code chunk-messages} (50 000): apply time and statement prepare time of full-size chunks.</li>
 * </ul>
 *
 * Run: {@code mvn -pl joxette-service -Pbench test -Dtest=RerouteBenchmark -Dbench.tier=W7
 * [-Dbench.storage=local,rustfs] [-Dbench.seed=<fixture-seed.ndjson>]}. Results go to
 * {@code target/bench-results/reroute-<run>/}: {@code <storage>.json} and {@code <storage>-chunks.csv}.
 */
@Tag("benchmark")
public class RerouteBenchmark {

    private static final Logger log = LoggerFactory.getLogger(RerouteBenchmark.class);
    private static final ObjectMapper JSON = JsonMapper.builder().enable(SerializationFeature.INDENT_OUTPUT).build();

    static final Instant SYNTHETIC_END = Instant.parse("2026-12-01T00:00:00Z");
    static final long SYNTHETIC_SEED = 42L;
    static final long W7_ROWS = 1_400_000;
    static final int W7_DAYS = 7;
    static final int LOAD_BATCH = 2_000;
    static final String TYPE = "fixture";
    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    static final MatcherConfig R2_MATCHER = new MatcherConfig("market", IdSource.VALUE, "$.marketSet.markets.market[0].id");

    @Test
    void run() throws Exception {
        String tier = System.getProperty("bench.tier", "W7");
        if (!tier.equals("W7")) throw new IllegalArgumentException("RerouteBenchmark runs the W7 tier, not " + tier);
        int days = Integer.getInteger("bench.days", W7_DAYS);
        long rows = Long.getLong("bench.rows", Math.round(W7_ROWS * days / (double) W7_DAYS));
        List<String> storages = Arrays.stream(System.getProperty("bench.storage", "local,rustfs").split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).toList();
        Optional.ofNullable(System.getProperty("bench.seed")).filter(s -> !s.isBlank()).map(Path::of).ifPresent(seed ->
                log.info("Seed {} ({}): W7 is synthetic, shaped by the committed profile derived from it", seed,
                        Files.exists(seed) ? "present" : "MISSING"));
        String runId = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").format(LocalDateTime.now());
        Path results = Files.createDirectories(Path.of("target", "bench-results", "reroute-" + runId));
        for (String storage : storages) {
            String name = storage + System.getProperty("bench.suffix", "");
            Map<String, Object> out = new Run(storage, runId, rows, days, name).execute();
            JSON.writeValue(results.resolve(name + ".json").toFile(), out);
            log.info("Re-route benchmark {} written to {}", name, results.resolve(name + ".json").toAbsolutePath());
        }
    }

    // ================================================================================================================
    // One storage
    // ================================================================================================================

    static final class Run {
        final String storage;
        final String runId;
        final long rows;
        final int days;
        final Path dir;
        final Path chunksCsv;
        BenchStore store;
        String dataPath;
        Connection conn;
        Connection reroute;
        Connection compactionConn;
        JoxetteProperties props;
        ConfigRepository config;
        IndexConfigRepository index;
        MessageRouter router;
        TimedChannel channel;
        TopicRecorder recorder;
        CompactionService compaction;
        CompactionLockManager locks;
        CassetteLifecycleService lifecycle;
        BackgroundTaskRegistry tasks;
        RerouteJobRepository jobs;
        LocalRerouteRunner runner;
        FixtureIndex fx = FixtureIndex.load();
        String topic = fx.topic();
        String generalTable = "general_" + SchemaManager.normalize(fx.topic());

        // Measurements
        final List<Chunk> chunks = new CopyOnWriteArrayList<>();
        final AtomicReference<Chunk> current = new AtomicReference<>();
        final Map<String, long[]> phases = new TreeMap<>();   // name -> {count, nanos}
        final List<long[]> liveBatches = new CopyOnWriteArrayList<>();   // {start, end, size}
        final Map<String, Object> compactionInfo = new LinkedHashMap<>();
        volatile Map<String, Object> filesAfterJob;
        volatile Map<String, Object> filesAfterCompaction;
        volatile CountDownLatch compactionDone = new CountDownLatch(1);
        volatile String label = "main";

        Run(String storage, String runId, long rows, int days, String name) throws Exception {
            this.storage = storage;
            this.runId = runId;
            this.rows = rows;
            this.days = days;
            this.dir = Files.createDirectories(Path.of("target", "bench-lakes", "reroute-" + runId + "-" + storage))
                    .toAbsolutePath();
            this.chunksCsv = Path.of("target", "bench-results", "reroute-" + runId, name + "-chunks.csv");
        }

        Map<String, Object> execute() throws Exception {
            Map<String, Object> out = new LinkedHashMap<>();
            try {
                open();
                out.put("environment", environment());
                long l0 = System.nanoTime();
                long loaded = load();
                out.put("load", Map.of("rows", loaded, "seconds", secs(System.nanoTime() - l0)));
                long c0 = System.nanoTime();
                Map<String, Object> pre = new LinkedHashMap<>();
                pre.put("filesBeforeCompaction", fileStats());
                runCompactionNow(List.of(TYPE, CompactionService.GENERAL_TARGET_PREFIX + topic));
                pre.put("seconds", secs(System.nanoTime() - c0));
                long k0 = System.nanoTime();
                var rebuilt = lifecycle.rebuildKnownEntities(Set.of(TYPE), reroute);
                pre.put("knownEntities", rebuilt.entities());
                pre.put("knownEntitiesSeconds", secs(System.nanoTime() - k0));
                out.put("preparation", pre);

                startRunner();
                LiveRecorder live = new LiveRecorder();
                live.start();
                Thread.sleep(Duration.ofSeconds(Long.getLong("bench.baselineSeconds", 30)));
                long baselineEnd = System.nanoTime();

                switchRules(true);
                out.put("main", runJob(true, null, null, baselineEnd));

                if (Boolean.parseBoolean(System.getProperty("bench.probe", "true"))) {
                    out.put("probe", probe());
                }
                live.stop();
                out.put("live", live.summary());
                writeChunksCsv();
            } finally {
                close();
            }
            return out;
        }

        // ---- setup -------------------------------------------------------------------------------------------------

        void open() throws Exception {
            Path catalog = dir.resolve("catalog.ducklake");
            if (storage.equals("rustfs")) {
                store = BenchStore.start();
                store.apply(latency());
                String bucket = store.createBucket("reroute-" + runId.toLowerCase());
                dataPath = "s3://" + bucket + "/";
            } else if (storage.equals("local")) {
                dataPath = Files.createDirectories(dir.resolve("files")) + "/";
            } else {
                throw new IllegalArgumentException("bench.storage: local or rustfs, not " + storage);
            }
            conn = DriverManager.getConnection("jdbc:duckdb:" + dir.resolve("config.duckdb"));
            try (Statement st = conn.createStatement()) {
                st.execute("INSTALL ducklake");
                st.execute("LOAD ducklake");
                if (store != null) {
                    st.execute("INSTALL httpfs");
                    st.execute("LOAD httpfs");
                    st.execute(store.duckdbSecretSql("bench_s3"));
                }
                st.execute("ATTACH 'ducklake:" + catalog + "' AS lake (DATA_PATH '" + dataPath + "')");
                st.execute("CALL lake.set_option('data_inlining_row_limit', " + LakeBuilder.INLINING_ROW_LIMIT + ")");
            }
            DuckDBTestSupport.initSchema(conn);
            HeadersHelper.registerMacros(conn);
            try (Statement st = conn.createStatement()) {
                st.execute(SchemaManager.generalCassetteDdl("lake", generalTable, "VARIANT"));
                st.execute(SchemaManager.entityCassetteDdl("lake", "entity_" + TYPE, "VARIANT"));
            }
            props = new JoxetteProperties();
            props.getCatalog().setPath(catalog.toString());
            props.getIndex().setEnabled(true);
            props.getSecurity().setErasureLedgerKey(K1);
            Optional.ofNullable(Long.getLong("bench.flushRows")).ifPresent(props.getReroute()::setFlushRows);

            config = new ConfigRepository(conn, props);
            index = new IndexConfigRepository(conn, props);
            config.upsertTopic(topic, fx.topicMode(), false);
            config.upsertEntityType(TYPE, 256);
            config.upsertSource(TYPE, topic, fx.sourceMode(), fx.matcherConfigs());
            index.replaceFields(topic, fx.indexedFieldConfigs());
            JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
            router = new MessageRouter(config, new EntityIdExtractor(), metrics, index, props);
            router.reload();

            reroute = ((org.duckdb.DuckDBConnection) conn).duplicate();
            compactionConn = ((org.duckdb.DuckDBConnection) conn).duplicate();
            locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
            compaction = new CompactionService(compactionConn, props, config, metrics, locks);
            channel = new TimedChannel(conn, props, metrics, this);
            channel.start();
            RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
            when(coordinator.activeTopics()).thenReturn(Set.of());
            lifecycle = new CassetteLifecycleService(conn, props, config, Optional.empty(), coordinator,
                    new ObjectMapper(), locks, channel, new EntityIndexScrubService(conn, locks));
            ErasureLedger ledger = new ErasureLedger(conn, props);
            ledger.initialize();
            lifecycle.setErasureLedger(ledger);
            jobs = new RerouteJobRepository(conn);
            tasks = new BackgroundTaskRegistry();
            tasks.start();
            this.metricsRef = metrics;
            this.ledgerRef = ledger;
        }

        JoxetteMetrics metricsRef;
        ErasureLedger ledgerRef;
        InFlightBatches inFlight = new InFlightBatches();

        void startRunner() {
            ConsumerSettings<String, byte[]> settings = ConsumerSettings.defaults("reroute-bench")
                    .bootstrapServers("localhost:1")
                    .keyDeserializer(new StringDeserializer())
                    .valueDeserializer(new ByteArrayDeserializer());
            recorder = new TopicRecorder(topic, settings, channel, 100, 250, router,
                    new KnownEntitiesRepository(DSL.using(conn, SQLDialect.DUCKDB)), "latest", metricsRef, inFlight);
            ChunkApply apply = new TimedApply(channel, ledgerRef, props, this);
            ThresholdCompactionTrigger trigger = this::triggerCompaction;
            runner = new LocalRerouteRunner(jobs, router, config, index, new RulesGate(router, inFlight), apply,
                    new KnownEntityDeltas(conn, ledgerRef), lifecycle, locks, channel, trigger, tasks,
                    new RerouteMetrics(metricsRef), reroute, props);
            BenchRerouteAccess.timings(runner, this::onPhase);
            BenchRerouteAccess.afterChunk(runner, this::onChunk);
            try {
                healthConn = ((org.duckdb.DuckDBConnection) conn).duplicate();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
            monitor = com.joxette.compaction.BenchCompactionAccess.startFileCountMonitor(healthConn, props, config,
                    metricsRef, this::monitorTrigger);
        }

        Connection healthConn;
        AutoCloseable monitor;

        void close() {
            try {
                if (monitor != null) monitor.close();
            } catch (Exception ignored) {
                // closing anyway
            }
            if (tasks != null) tasks.stop();
            if (channel != null) channel.stop();
            for (Connection c : new Connection[]{reroute, compactionConn, healthConn, conn}) {
                try {
                    if (c != null) c.close();
                } catch (SQLException ignored) {
                    // closing anyway
                }
            }
            if (store != null) store.close();
        }

        Map<String, Object> environment() throws SQLException {
            Map<String, Object> env = new LinkedHashMap<>();
            env.put("storage", storage);
            env.put("dataPath", store == null ? "local directory" : "rustfs 1.0.7 (Testcontainers, Toxiproxy " + latency() + ")");
            env.put("latency", store == null ? null : latency().name());
            env.put("rows", rows);
            env.put("days", days);
            env.put("duckdb", scalarString("SELECT version()"));
            env.put("java", System.getProperty("java.version"));
            env.put("cpus", Runtime.getRuntime().availableProcessors());
            env.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
            JoxetteProperties.Reroute r = props.getReroute();
            env.put("reroute", Map.of("chunkMessages", r.getChunkMessages(), "pauseMax", r.getPauseMax().toString(),
                    "pauseMinGap", r.getPauseMinGap().toString(), "maxWindowMessages", r.getMaxWindowMessages(),
                    "flushRows", r.getFlushRows()));
            env.put("liveRatePerSecond", liveRate());
            env.put("liveBatchMs", liveBatchMs());
            return env;
        }

        // ---- load --------------------------------------------------------------------------------------------------

        long load() throws SQLException {
            SyntheticGenerator gen = new SyntheticGenerator(LakeBuilder.committedProfile(), SYNTHETIC_SEED, SYNTHETIC_END);
            long n = 0;
            int flushes = 0;
            long started = System.nanoTime();
            try (CassetteBatchWriter general = new CassetteBatchWriter(topic, conn,
                         r -> recordedAt(r.timestamp(), r.partition(), r.offset()));
                 EntityCassetteBatchWriter entities = new EntityCassetteBatchWriter(conn,
                         m -> recordedAt(m.timestampMs(), m.partition(), m.offset()));
                 Stream<ConsumerRecord<String, byte[]>> stream = gen.generate(rows, Duration.ofDays(days))) {
                Iterator<ConsumerRecord<String, byte[]>> it = stream.iterator();
                List<ConsumerRecord<String, byte[]>> batch = new ArrayList<>(LOAD_BATCH);
                while (it.hasNext()) {
                    batch.add(it.next());
                    if (batch.size() == LOAD_BATCH || !it.hasNext()) {
                        write(batch, general, entities);
                        n += batch.size();
                        batch.clear();
                        flushes += thresholdFlush();
                        if (n % 200_000 == 0) {
                            log.info("[{}] loaded {} of {} rows ({} s)", storage, n, rows,
                                    (System.nanoTime() - started) / 1_000_000_000);
                        }
                    }
                }
            }
            try (Statement st = conn.createStatement()) {
                st.execute("CALL ducklake_flush_inlined_data('lake')");
            }
            log.info("[{}] loaded {} rows with {} threshold flushes in {} s", storage, n, flushes,
                    (System.nanoTime() - started) / 1_000_000_000);
            return n;
        }

        /** As {@code LakeBuilder}: one routing snapshot per batch, production's writers. */
        void write(List<ConsumerRecord<String, byte[]>> batch, CassetteBatchWriter general,
                   EntityCassetteBatchWriter entities) throws SQLException {
            MessageRouter.RoutingSnapshot routing = router.snapshot();
            TopicIndexPlan plan = routing.plan(topic);
            boolean indexing = router.indexEnabled() && !plan.isEmpty();
            List<ConsumerRecord<String, byte[]>> generalRows = new ArrayList<>(batch.size());
            List<String> types = new ArrayList<>(batch.size());
            List<IndexedMetadata> metadata = new ArrayList<>(batch.size());
            List<WriteBatch.EntityWriteItem> items = new ArrayList<>(batch.size());
            for (ConsumerRecord<String, byte[]> record : batch) {
                KafkaMessage msg = message(record);
                RouteDecision d = routing.route(msg);
                if (d.generalRoute() != null) {
                    generalRows.add(record);
                    types.add(d.generalRoute().messageType());
                    metadata.add(d.metadata());
                }
                if (!d.entityRoutes().isEmpty()) items.add(new WriteBatch.EntityWriteItem(d.entityRoutes(), msg, d.metadata()));
            }
            String schema = indexing ? plan.schema() : null;
            general.writeBatch(generalRows, types, indexing ? metadata : null, schema);
            entities.writeBatch(items, schema);
        }

        KafkaMessage message(ConsumerRecord<String, byte[]> record) {
            List<KafkaMessage.Header> headers = new ArrayList<>();
            record.headers().forEach(h -> headers.add(new KafkaMessage.Header(h.key(), h.value())));
            return new KafkaMessage(topic, record.partition(), record.offset(), record.timestamp(), record.key(),
                    record.value(), List.copyOf(headers));
        }

        int thresholdFlush() throws SQLException {
            int flushed = 0;
            long limit = props.getCompaction().getThreshold().getInlinedFlushRows();
            for (String table : List.of(generalTable, "entity_" + TYPE)) {
                if (com.joxette.compaction.CassetteCatalogStats.inlinedRowCount(conn, table) > limit) {
                    try (Statement st = conn.createStatement()) {
                        st.execute("CALL ducklake_flush_inlined_data('lake', table_name => '" + table + "')");
                    }
                    flushed++;
                }
            }
            return flushed;
        }

        /** {@code LakeBuilder.recordedAt}: kafka_timestamp plus a deterministic 50–499 ms. */
        static Instant recordedAt(long timestampMs, int partition, long offset) {
            long h = mix(0x5EEDL ^ mix(((long) partition << 48) ^ offset));
            return Instant.ofEpochMilli(timestampMs + 50 + Math.floorMod(h, 450L));
        }

        static long mix(long z) {
            z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
            z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
            return z ^ (z >>> 31);
        }

        // ---- compaction ----------------------------------------------------------------------------------------------

        void runCompactionNow(List<String> targets) throws SQLException {
            CompactionRun r = compaction.beginRun(TriggerSource.THRESHOLD, targets);
            compaction.executeRun(r.id(), targets, TriggerSource.THRESHOLD);
            compactionInfo.put("preparationRun", compactionRow(r.id()));
        }

        /** The job's post-segment request, run as production's threshold run on its own thread. */
        ThresholdCompactionTrigger.Outcome triggerCompaction(List<String> targets) {
            Map<String, Object> before;
            try {
                before = fileStats();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
            ThresholdCompactionTrigger.Outcome o = runThreshold(targets, label + "PostSegmentRun", compactionDone);
            postSegmentOutcome = o.name();
            filesAfterJob = before;   // BUSY: nothing runs, "after compaction" stays empty
            return o;
        }

        volatile String postSegmentOutcome;
        final List<Map<String, Object>> monitorRuns = new CopyOnWriteArrayList<>();

        /** The file-count monitor's request (production's CassetteFileCountMonitor, every check-interval). */
        ThresholdCompactionTrigger.Outcome monitorTrigger(List<String> targets) {
            return runThreshold(targets, null, null);
        }

        /** A threshold run on its own thread, as the compaction singleton runs it; BUSY while one runs. */
        synchronized ThresholdCompactionTrigger.Outcome runThreshold(List<String> targets, String key,
                                                                     CountDownLatch done) {
            if (compaction.isRunning()) return ThresholdCompactionTrigger.Outcome.BUSY;
            CompactionRun r;
            try {
                r = compaction.beginRun(TriggerSource.THRESHOLD, targets);
            } catch (Exception e) {
                return ThresholdCompactionTrigger.Outcome.BUSY;
            }
            String l = label;
            Thread.ofVirtual().name("bench-compaction").start(() -> {
                long t0 = System.nanoTime();
                compaction.executeRun(r.id(), targets, TriggerSource.THRESHOLD);
                long took = System.nanoTime() - t0;
                try {
                    Map<String, Object> row = compactionRow(r.id());
                    row.put("seconds", secs(took));
                    row.put("targets", targets);
                    row.put("during", l);
                    if (key != null) {
                        filesAfterCompaction = fileStats();
                        compactionInfo.put(key, row);
                    } else {
                        monitorRuns.add(row);
                    }
                } catch (SQLException e) {
                    log.warn("compaction stats failed", e);
                } finally {
                    if (done != null) done.countDown();
                }
            });
            return ThresholdCompactionTrigger.Outcome.ACCEPTED;
        }

        Map<String, Object> compactionRow(long id) throws SQLException {
            Map<String, Object> row = new LinkedHashMap<>();
            synchronized (conn) {
                try (PreparedStatement ps = conn.prepareStatement("SELECT status, files_processed, files_created, "
                        + "error_message, epoch_ms(completed_at) - epoch_ms(started_at) FROM compaction_history WHERE id = ?")) {
                    ps.setLong(1, id);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            row.put("status", rs.getString(1));
                            row.put("filesProcessed", rs.getLong(2));
                            row.put("filesCreated", rs.getLong(3));
                            row.put("error", rs.getString(4));
                            row.put("historyMillis", rs.getLong(5));
                        }
                    }
                }
            }
            return row;
        }

        /** Per table: data files, bytes, average, delete files, rows, inlined rows. */
        Map<String, Object> fileStats() throws SQLException {
            Map<String, Object> out = new LinkedHashMap<>();
            synchronized (conn) {
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT table_name, file_count, file_size_bytes, delete_file_count, delete_file_size_bytes"
                                + " FROM ducklake_table_info('lake') ORDER BY table_name")) {
                    while (rs.next()) {
                        String t = rs.getString(1);
                        long files = rs.getLong(2);
                        long bytes = rs.getLong(3);
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("dataFiles", files);
                        m.put("dataBytes", bytes);
                        m.put("avgFileBytes", files == 0 ? 0 : bytes / files);
                        m.put("deleteFiles", rs.getLong(4));
                        m.put("deleteBytes", rs.getLong(5));
                        out.put(t, m);
                    }
                }
                for (String t : out.keySet()) {
                    @SuppressWarnings("unchecked") Map<String, Object> m = (Map<String, Object>) out.get(t);
                    m.put("inlinedRows", com.joxette.compaction.CassetteCatalogStats.inlinedRowCount(conn, t));
                    m.put("rows", scalarLong("SELECT count(*) FROM lake.main." + t));
                }
            }
            return out;
        }

        // ---- the job ---------------------------------------------------------------------------------------------

        /** R1 → R2 (a new first matcher), or back. */
        void switchRules(boolean toR2) throws SQLException {
            List<MatcherConfig> matchers = new ArrayList<>();
            if (toR2) matchers.add(R2_MATCHER);
            matchers.addAll(fx.matcherConfigs());
            config.upsertSource(TYPE, topic, fx.sourceMode(), matchers);
            router.reload();
        }

        Map<String, Object> runJob(boolean wholeTopic, Instant from, Instant to, long baselineEnd) throws Exception {
            Map<String, Object> out = new LinkedHashMap<>();
            int chunksBefore = chunks.size();
            lastDone = 0;
            synchronized (phases) {
                phases.clear();
            }
            compactionDone = new CountDownLatch(1);
            postSegmentOutcome = null;
            filesAfterJob = null;
            filesAfterCompaction = null;
            out.put("filesBefore", fileStats());
            String id = UUID.randomUUID().toString();
            jobs.insert(new RerouteJob(id, topic, from, to, wholeTopic, Set.of("index", "messageTypes"), List.of(),
                    RerouteStatus.PENDING, null, Instant.now(), null, null, null, RerouteProgress.initial(),
                    RerouteCounts.zero(), false, false, true, false, null));
            long t0 = System.nanoTime();
            long jobStartMs = System.currentTimeMillis();
            runner.start(id);
            AtomicLong lastLog = new AtomicLong(System.nanoTime());
            long capNanos = Duration.ofMinutes(Long.getLong("bench.maxJobMinutes", 0)).toNanos();
            AtomicBoolean capped = new AtomicBoolean();
            List<Map<String, Object>> timeline = new ArrayList<>();
            jobT0 = t0;
            await().atMost(Duration.ofHours(Long.getLong("bench.maxJobHours", 4))).pollInterval(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        RerouteJob j = jobs.find(id).orElseThrow();
                        if (System.nanoTime() - lastLog.get() > 60_000_000_000L) {
                            lastLog.set(System.nanoTime());
                            long ie;
                            long ig;
                            synchronized (conn) {
                                ie = com.joxette.compaction.CassetteCatalogStats.inlinedRowCount(conn, "entity_" + TYPE);
                                ig = com.joxette.compaction.CassetteCatalogStats.inlinedRowCount(conn, generalTable);
                            }
                            timeline.add(Map.of("seconds", secs(System.nanoTime() - t0), "messagesDone",
                                    j.progress().messagesDone(), "chunks", j.progress().chunksDone(),
                                    "inlinedEntityRows", ie, "inlinedGeneralRows", ig));
                            log.info("[{} {}] {} {} of {} messages, {} chunks, inlined rows entity {} general {}",
                                    storage, label, j.status(), j.progress().messagesDone(),
                                    j.progress().messagesTotal(), j.progress().chunksDone(), ie, ig);
                        }
                        if (capNanos > 0 && !capped.get() && System.nanoTime() - t0 > capNanos) {
                            capped.set(true);
                            log.info("[{} {}] cap of {} reached: cancelling the job", storage, label, capNanos);
                            jobs.requestCancel(id);
                        }
                        assertThat(j.status().terminal() || j.status() == RerouteStatus.INTERRUPTED)
                                .as("job %s ended", id).isTrue();
                    });
            long jobNanos = System.nanoTime() - t0;
            RerouteJob done = jobs.find(id).orElseThrow();
            boolean compacted = "ACCEPTED".equals(postSegmentOutcome) && compactionDone.await(2, TimeUnit.HOURS);
            long withCompactionNanos = System.nanoTime() - t0;
            out.put("status", done.status().name());
            out.put("cappedAfterMinutes", capped.get() ? Long.getLong("bench.maxJobMinutes", 0) : null);
            out.put("timeline", timeline);
            out.put("error", done.error() == null ? null : done.error().reason() + ": " + done.error().message());
            out.put("counts", done.counts());
            out.put("chunksDone", done.progress().chunksDone());
            out.put("segments", done.progress().segment() == null ? 0 : done.progress().segment().count());
            out.put("jobSeconds", secs(jobNanos));
            out.put("jobPlusCompactionSeconds", secs(withCompactionNanos));
            out.put("jobStartMs", jobStartMs);
            long read = done.counts().messagesRead();
            out.put("messagesPerHour", Math.round(read / (jobNanos / 3.6e12)));
            out.put("filesAfterJob", filesAfterJob);
            out.put("filesAfterCompaction", compacted ? filesAfterCompaction : null);
            out.put("compaction", compactionInfo.get(label + "PostSegmentRun"));
            out.put("postSegmentRequest", postSegmentOutcome);
            out.put("monitorRuns", monitorRuns.stream().filter(m -> label.equals(m.get("during"))).toList());
            out.put("filesAtEnd", fileStats());
            Map<String, Object> ph = new LinkedHashMap<>();
            synchronized (phases) {
                phases.forEach((k, v) -> ph.put(k, Map.of("count", v[0], "seconds", secs(v[1]))));
            }
            out.put("phases", ph);
            List<Chunk> mine = chunks.subList(chunksBefore, chunks.size());
            out.put("apply", applySummary(mine));
            out.put("stalls", stallSummary(mine, baselineEnd));
            return out;
        }

        Map<String, Object> probe() throws Exception {
            label = "probe";
            JoxetteProperties.Reroute r = props.getReroute();
            Duration pauseMax = r.getPauseMax();
            Duration gap = r.getPauseMinGap();
            r.setPauseMax(Duration.ofSeconds(60));
            r.setPauseMinGap(Duration.ofMillis(200));
            try {
                switchRules(false);
                Instant from = Instant.ofEpochMilli(scalarLong("SELECT epoch_ms(min(kafka_timestamp)) FROM lake.main."
                        + generalTable));
                Instant to = from.plus(Duration.ofHours(Long.getLong("bench.probeHours", 48)));
                Map<String, Object> out = runJob(false, from, to, System.nanoTime());
                out.put("settings", Map.of("pauseMax", "PT60S", "pauseMinGap", "PT0.2S", "from", from.toString(),
                        "to", to.toString()));
                return out;
            } finally {
                r.setPauseMax(pauseMax);
                r.setPauseMinGap(gap);
            }
        }

        // ---- measurement hooks -----------------------------------------------------------------------------------

        void onPhase(String phase, long nanos) {
            synchronized (phases) {
                long[] v = phases.computeIfAbsent(phase, k -> new long[2]);
                v[0]++;
                v[1] += nanos;
            }
            if (phase.equals("GAP")) {
                Chunk c = new Chunk(label, System.nanoTime() - jobT0);
                chunks.add(c);
                current.set(c);
            }
            Chunk c = current.get();
            if (c != null) c.phases.merge(phase, nanos, Long::sum);
        }

        long lastDone;
        volatile long jobT0;

        void onChunk(RerouteJob j) {
            Chunk c = current.get();
            if (c == null) return;
            long done = j.progress().messagesDone();
            c.messages = done - lastDone;
            lastDone = done;
        }

        Map<String, Object> applySummary(List<Chunk> mine) {
            Map<String, Object> out = new LinkedHashMap<>();
            List<Chunk> applied = mine.stream().filter(c -> c.task != null).toList();
            out.put("attempts", applied.size());
            out.put("outcomes", mine.stream().filter(c -> c.outcome != null)
                    .collect(java.util.stream.Collectors.groupingBy(c -> c.outcome, TreeMap::new,
                            java.util.stream.Collectors.counting())));
            out.put("queueWaitSeconds", secs(applied.stream().mapToLong(c -> c.task.start - c.task.submitted).sum()));
            out.put("taskSeconds", secs(applied.stream().mapToLong(c -> c.task.end - c.task.start).sum()));
            out.put("maxTaskMillis", ms(applied.stream().mapToLong(c -> c.task.end - c.task.start).max().orElse(0)));
            out.put("maxQueueWaitMillis", ms(applied.stream().mapToLong(c -> c.task.start - c.task.submitted).max().orElse(0)));
            out.put("maxChunkMessages", mine.stream().mapToLong(c -> c.messages).max().orElse(0));
            Map<String, long[]> stmts = new TreeMap<>();
            for (Chunk c : applied) {
                for (Stmt s : c.task.statements) {
                    long[] v = stmts.computeIfAbsent(s.kind, k -> new long[5]);
                    v[0]++;
                    v[1] += s.prepare;
                    v[2] += s.execute;
                    v[3] = Math.max(v[3], s.prepare);
                    v[4] = Math.max(v[4], s.params);
                }
            }
            Map<String, Object> st = new LinkedHashMap<>();
            stmts.forEach((k, v) -> st.put(k, Map.of("count", v[0], "prepareSeconds", secs(v[1]),
                    "executeSeconds", secs(v[2]), "maxPrepareMillis", ms(v[3]), "maxParams", v[4])));
            out.put("statements", st);
            // Size buckets: per-message task cost
            List<Map<String, Object>> bySize = new ArrayList<>();
            for (long[] range : new long[][]{{1, 5_000}, {5_001, 20_000}, {20_001, 49_999}, {50_000, 50_000}}) {
                List<Chunk> in = applied.stream().filter(c -> c.messages >= range[0] && c.messages <= range[1]).toList();
                if (in.isEmpty()) continue;
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("messages", range[0] + ".." + range[1]);
                b.put("chunks", in.size());
                b.put("avgMessages", in.stream().mapToLong(c -> c.messages).average().orElse(0));
                b.put("avgTaskMillis", in.stream().mapToLong(c -> c.task.end - c.task.start).average().orElse(0) / 1e6);
                b.put("maxTaskMillis", ms(in.stream().mapToLong(c -> c.task.end - c.task.start).max().orElse(0)));
                b.put("avgInsertPrepareMillis", in.stream().mapToLong(c -> c.prepare("INSERT entity")).average()
                        .orElse(0) / 1e6);
                b.put("avgGeneralUpdatePrepareMillis", in.stream().mapToLong(c -> c.prepare("UPDATE general"))
                        .average().orElse(0) / 1e6);
                bySize.add(b);
            }
            out.put("bySize", bySize);
            return out;
        }

        /** Per chunk: the longest live batch submit overlapping its apply task; and the baseline outside tasks. */
        Map<String, Object> stallSummary(List<Chunk> mine, long baselineEnd) {
            List<long[]> batches = List.copyOf(liveBatches);
            long maxStall = 0;
            List<Long> perChunk = new ArrayList<>();
            for (Chunk c : mine) {
                if (c.task == null) continue;
                long worst = 0;
                for (long[] b : batches) {
                    if (b[0] < c.task.end && b[1] > c.task.start) worst = Math.max(worst, b[1] - b[0]);
                }
                c.maxStall = worst;
                perChunk.add(worst);
                maxStall = Math.max(maxStall, worst);
            }
            List<Long> baseline = batches.stream().filter(b -> b[1] <= baselineEnd).map(b -> b[1] - b[0]).sorted().toList();
            List<Long> sorted = perChunk.stream().sorted().toList();
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("maxStallMillis", ms(maxStall));
            out.put("p50ChunkStallMillis", sorted.isEmpty() ? 0 : ms(sorted.get(sorted.size() / 2)));
            out.put("p95ChunkStallMillis", sorted.isEmpty() ? 0 : ms(sorted.get((int) (sorted.size() * 0.95))));
            out.put("chunksWithAStall", perChunk.stream().filter(v -> v > 0).count());
            out.put("baselineBatches", baseline.size());
            out.put("baselineP50Millis", baseline.isEmpty() ? 0 : ms(baseline.get(baseline.size() / 2)));
            out.put("baselineMaxMillis", baseline.isEmpty() ? 0 : ms(baseline.getLast()));
            return out;
        }

        void writeChunksCsv() throws Exception {
            StringBuilder sb = new StringBuilder("label,chunk,at_s,messages,outcome,gap_ms,checks_ms,read_ms,desired_ms,"
                    + "locks_ms,apply_call_ms,queue_ms,task_ms,deltas_ms,progress_ms,insert_prepare_ms,insert_exec_ms,"
                    + "entity_update_prepare_ms,entity_update_exec_ms,entity_delete_prepare_ms,entity_delete_exec_ms,"
                    + "general_update_prepare_ms,general_update_exec_ms,other_ms,max_stall_ms\n");
            int i = 0;
            for (Chunk c : chunks) {
                Task t = c.task;
                sb.append(c.label).append(',').append(i++).append(',').append(secs(c.offset)).append(',')
                        .append(c.messages).append(',')
                        .append(c.outcome).append(',');
                for (String p : List.of("GAP", "CHECKS", "READ", "DESIRED", "LOCKS", "APPLY")) {
                    sb.append(fmt(c.phases.getOrDefault(p, 0L))).append(',');
                }
                sb.append(t == null ? "" : fmt(t.start - t.submitted)).append(',')
                        .append(t == null ? "" : fmt(t.end - t.start)).append(',')
                        .append(fmt(c.phases.getOrDefault("DELTAS", 0L))).append(',')
                        .append(fmt(c.phases.getOrDefault("PROGRESS", 0L))).append(',');
                for (String k : List.of("INSERT entity", "UPDATE entity", "DELETE entity", "UPDATE general")) {
                    sb.append(fmt(c.prepare(k))).append(',').append(fmt(c.execute(k))).append(',');
                }
                long other = t == null ? 0 : t.statements.stream()
                        .filter(s -> !s.kind.endsWith("entity") && !s.kind.equals("UPDATE general"))
                        .mapToLong(s -> s.prepare + s.execute).sum();
                sb.append(fmt(other)).append(',').append(fmt(c.maxStall)).append('\n');
            }
            Files.writeString(chunksCsv, sb.toString());
        }

        // ---- live recorder ---------------------------------------------------------------------------------------

        /** {@code bench.latency}: the rustfs Toxiproxy profile, P0 (default), P1 or P2. */
        LatencyProfile latency() {
            return LatencyProfile.valueOf(System.getProperty("bench.latency", "P0"));
        }

        int liveRate() {
            return Integer.getInteger("bench.liveRate", 20);
        }

        int liveBatchMs() {
            return Integer.getInteger("bench.liveBatchMs", 250);
        }

        final class LiveRecorder {
            final AtomicBoolean running = new AtomicBoolean(true);
            final AtomicLong recorded = new AtomicLong();
            final AtomicLong failures = new AtomicLong();
            Thread thread;

            void start() {
                if (liveRate() <= 0) return;   // the control run: no recorder
                SyntheticGenerator gen = new SyntheticGenerator(LakeBuilder.committedProfile(), 7L,
                        Instant.now().plus(Duration.ofDays(30)));
                Iterator<ConsumerRecord<String, byte[]>> source = gen.generate(5_000_000, Duration.ofDays(30)).iterator();
                int perBatch = Math.max(1, liveRate() * liveBatchMs() / 1000);
                thread = Thread.ofVirtual().name("bench-live-recorder").start(() -> {
                    long next = System.nanoTime();
                    while (running.get()) {
                        List<ConsumerRecord<String, byte[]>> batch = new ArrayList<>(perBatch);
                        long now = System.currentTimeMillis();
                        for (int i = 0; i < perBatch && source.hasNext(); i++) {
                            ConsumerRecord<String, byte[]> r = source.next();
                            batch.add(new ConsumerRecord<>(topic, r.partition(), 1_000_000_000L + r.offset(), now,
                                    TimestampType.CREATE_TIME, -1, -1, r.key(), r.value(), r.headers(), Optional.empty()));
                        }
                        try {
                            RecorderAccess.submitWriteBatch(recorder, RecorderAccess.buildWriteBatch(recorder, batch));
                            recorded.addAndGet(batch.size());
                        } catch (Exception e) {
                            failures.incrementAndGet();
                            log.warn("live batch failed: {}", e.toString());
                        }
                        next += liveBatchMs() * 1_000_000L;
                        long wait = next - System.nanoTime();
                        if (wait > 0) {
                            try {
                                Thread.sleep(Duration.ofNanos(wait));
                            } catch (InterruptedException e) {
                                return;
                            }
                        } else {
                            next = System.nanoTime();   // behind (a stall): don't burst to catch up
                        }
                    }
                });
            }

            void stop() throws InterruptedException {
                running.set(false);
                if (thread != null) thread.join();
            }

            Map<String, Object> summary() {
                return Map.of("recorded", recorded.get(), "failures", failures.get(), "batches", liveBatches.size());
            }
        }

        // ---- small helpers ---------------------------------------------------------------------------------------

        long scalarLong(String sql) throws SQLException {
            synchronized (conn) {
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
                    rs.next();
                    return rs.getLong(1);
                }
            }
        }

        String scalarString(String sql) throws SQLException {
            synchronized (conn) {
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
                    rs.next();
                    return rs.getString(1);
                }
            }
        }
    }

    static double secs(long nanos) {
        return Math.round(nanos / 1e7) / 100.0;
    }

    static double ms(long nanos) {
        return Math.round(nanos / 1e4) / 100.0;
    }

    static String fmt(long nanos) {
        return String.format(java.util.Locale.ROOT, "%.1f", nanos / 1e6);
    }

    // ================================================================================================================
    // Measurement types
    // ================================================================================================================

    /** One chunk attempt (from its GAP phase on). */
    static final class Chunk {
        final String label;
        final Map<String, Long> phases = new java.util.concurrent.ConcurrentHashMap<>();
        volatile Task task;
        volatile String outcome;
        volatile long messages;
        volatile long maxStall;

        final long offset;

        Chunk(String label, long offset) {
            this.label = label;
            this.offset = offset;
        }

        long prepare(String kind) {
            Task t = task;
            return t == null ? 0 : t.statements.stream().filter(s -> s.kind.equals(kind)).mapToLong(s -> s.prepare).sum();
        }

        long execute(String kind) {
            Task t = task;
            return t == null ? 0 : t.statements.stream().filter(s -> s.kind.equals(kind)).mapToLong(s -> s.execute).sum();
        }
    }

    /** One maintenance task: submitted, started and ended ({@link System#nanoTime()}) and its statements. */
    static final class Task {
        final long submitted;
        volatile long start;
        volatile long end;
        final List<Stmt> statements = new CopyOnWriteArrayList<>();

        Task(long submitted) {
            this.submitted = submitted;
        }
    }

    /** One statement of a task: kind, bound parameters, prepare and execute time (ns). */
    static final class Stmt {
        final String kind;
        final long params;
        final long prepare;
        volatile long execute;

        Stmt(String kind, long params, long prepare) {
            this.kind = kind;
            this.params = params;
            this.prepare = prepare;
        }
    }

    static String kind(String sql) {
        String head = sql.length() > 64 ? sql.substring(0, 64) : sql;
        String verb = head.strip().split("\\s+", 2)[0].toUpperCase(java.util.Locale.ROOT);
        if (head.contains("lake.main.entity_")) return verb + " entity";
        if (head.contains("lake.main.general_")) return verb + " general";
        return verb;
    }

    static long params(String sql) {
        long n = 0;
        for (int i = 0; i < sql.length(); i++) if (sql.charAt(i) == '?') n++;
        return n;
    }

    /** Production's channel, timing recorder submits and wrapping maintenance tasks to time them and their statements. */
    static final class TimedChannel extends DuckLakeWriteChannel {
        private final Run run;

        TimedChannel(Connection conn, JoxetteProperties props, JoxetteMetrics metrics, Run run) {
            super(conn, props, new CassetteRecordingBus(props), metrics);
            this.run = run;
        }

        @Override
        public WriteResult submit(WriteBatch batch) throws InterruptedException {
            long t0 = System.nanoTime();
            try {
                return super.submit(batch);
            } finally {
                run.liveBatches.add(new long[]{t0, System.nanoTime(), batch.recordCount()});
            }
        }

        @Override
        public <T> MaintenanceTask<T> submitMaintenance(String description, DuckDbSession.SqlQuery<T> work)
                throws InterruptedException {
            Task task = new Task(System.nanoTime());
            Chunk chunk = run.current.get();
            if (chunk != null) chunk.task = task;
            return super.submitMaintenance(description, c -> {
                task.start = System.nanoTime();
                try {
                    return work.run(timed(c, task));
                } finally {
                    task.end = System.nanoTime();
                }
            });
        }

        private static Connection timed(Connection conn, Task task) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, m, args) -> {
                        if (m.getName().equals("prepareStatement") && args != null && args[0] instanceof String sql) {
                            long t0 = System.nanoTime();
                            PreparedStatement ps = (PreparedStatement) invoke(conn, m, args);
                            Stmt s = new Stmt(kind(sql), params(sql), System.nanoTime() - t0);
                            task.statements.add(s);
                            return timedStatement(ps, PreparedStatement.class, s, null);
                        }
                        Object r = invoke(conn, m, args);
                        if (r instanceof Statement st && m.getName().equals("createStatement")) {
                            return timedStatement(st, Statement.class, null, task);
                        }
                        return r;
                    });
        }

        private static <S extends Statement> S timedStatement(S st, Class<S> type, Stmt prepared, Task task) {
            return type.cast(Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{type},
                    (proxy, m, args) -> {
                        if (!m.getName().startsWith("execute")) return invoke(st, m, args);
                        long t0 = System.nanoTime();
                        try {
                            return invoke(st, m, args);
                        } finally {
                            long took = System.nanoTime() - t0;
                            if (prepared != null) {
                                prepared.execute += took;
                            } else if (args != null && args[0] instanceof String sql) {
                                Stmt s = new Stmt(kind(sql), 0, 0);
                                s.execute = took;
                                task.statements.add(s);
                            }
                        }
                    }));
        }

        private static Object invoke(Object target, Method m, Object[] args) throws Throwable {
            try {
                return m.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }

    /** Production's apply, recording each outcome on the current chunk. */
    static final class TimedApply extends ChunkApply {
        private final Run run;

        TimedApply(DuckLakeWriteChannel channel, ErasureLedger ledger, JoxetteProperties props, Run run) {
            super(channel, ledger, props);
            this.run = run;
        }

        @Override
        public ApplyOutcome apply(Input input, ReroutePlanner.Chunk chunk, Duration budget)
                throws InterruptedException, SQLException {
            Chunk c = run.current.get();
            try {
                ApplyOutcome o = super.apply(input, chunk, budget);
                if (c != null) c.outcome = o.getClass().getSimpleName();
                return o;
            } catch (java.util.concurrent.RejectedExecutionException e) {
                if (c != null) c.outcome = "Rejected";
                throw e;
            }
        }
    }
}
