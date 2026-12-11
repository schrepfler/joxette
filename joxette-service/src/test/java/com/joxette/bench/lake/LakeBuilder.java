package com.joxette.bench.lake;

import com.joxette.bench.BenchStore;
import com.joxette.bench.LatencyProfile;
import com.joxette.bench.data.ShapeProfile;
import com.joxette.compaction.BenchCompactionAccess;
import com.joxette.compaction.CassetteCatalogStats;
import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.recording.WriteBatch;
import com.joxette.replay.HeadersHelper;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.RouteDecision;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Builds the benchmark's lakes on the {@link BenchStore} (spec 6.1, 6.3, 7.3) through the production write path: the
 * records are cut into batches of {@value #BATCH_SIZE}, each batch is routed through one {@code router.snapshot()} and
 * written with {@link CassetteBatchWriter#writeBatch(List, List, List, String)} and {@link EntityCassetteBatchWriter}, as
 * {@code TopicRecorder.buildWriteBatch} does; tables come from {@link SchemaManager}'s DDL (VARIANT metadata), the
 * catalog's {@code data_inlining_row_limit} is {@value #INLINING_ROW_LIMIT}.
 *
 * <p>Fresh-state realism: batches are no larger than the inlining limit, so they stay inlined as a low-rate recorder's
 * batches do; after a batch, every table holding more than the production threshold
 * ({@code joxette.compaction.threshold.inlined-flush-rows}, 50 000) is flushed with the threshold run's per-table
 * flush; the build ends with {@code ducklake_flush_inlined_data('lake')}, after which no table holds an inlined row
 * (checked). Each row's {@code recorded_at} is its {@code kafka_timestamp} plus a deterministic 50–499 ms delay (the
 * writers' recorded-at seam), the same for the general and the entity copy of a message, so partitions by
 * {@code epoch_day/epoch_month(recorded_at)} follow the data's time span as they would in production.
 *
 * <p>Each lake is one directory under the work dir ({@code catalog.ducklake} plus the {@code config.duckdb} it was written
 * with) and one bucket, {@code <dataset>-<layout>-<state>}, written through the proxy with {@link LatencyProfile#P0}.
 *
 * <p>{@link #compactInPlace} compacts a measured fresh lake itself (how runs go: fresh, then compacted). {@link #compactedTwin}
 * keeps both states side by side (for tests): it never touches the fresh lake: it copies the catalog directory and the bucket's objects,
 * re-points the copy at the new bucket (the stored {@code data_path}, and the production attach's
 * {@code OVERRIDE_DATA_PATH}), checks that every live file of the copy resolves into the new bucket, and only then runs
 * the production {@code ducklake_merge_adjacent_files} call (bounded batches until nothing is left to merge), snapshot
 * expiry and file cleanup.
 *
 * <p>Not thread-safe; build one lake at a time.
 */
public final class LakeBuilder {

    private static final Logger log = LoggerFactory.getLogger(LakeBuilder.class);

    /** Production {@code joxette.catalog.inlining-row-limit}. */
    public static final int INLINING_ROW_LIMIT = 2_000;
    /** Rows per write batch: at most the inlining limit, so batches inline as a real low-rate recorder's do. */
    public static final int BATCH_SIZE = INLINING_ROW_LIMIT;
    /** Seed of the recorded_at delay. */
    static final long DELAY_SEED = 0x5EEDL;

    static final String CATALOG_FILE = "catalog.ducklake";
    private static final String SECRET = "bench_s3";

    private final BenchStore store;
    private final Path workDir;
    private final ShapeProfile profile;
    private int batchSize = BATCH_SIZE;
    private long flushRows = BenchCompactionAccess.inlinedFlushRows();
    /** Inlined rows (all tables) seen just before each fresh lake's flush, by catalog file. */
    private final Map<Path, Long> inlinedBeforeFlush = new ConcurrentHashMap<>();

    /** Lakes under {@code target/bench-lakes/<new dir>}, routed with the committed shape profile's plan check. */
    public LakeBuilder(BenchStore store) {
        this(store, newWorkDir(), committedProfile());
    }

    public LakeBuilder(BenchStore store, Path workDir, ShapeProfile profile) {
        this.store = store;
        this.workDir = workDir;
        this.profile = profile;
    }

    /** Test seam: rows per write batch (default {@value #BATCH_SIZE}). */
    LakeBuilder withBatchSize(int batchSize) {
        if (batchSize <= 0) throw new IllegalArgumentException("batch size " + batchSize);
        this.batchSize = batchSize;
        return this;
    }

    /** Test seam: a table is flushed once it holds more inlined rows than this (default: the production threshold). */
    LakeBuilder withFlushRows(long flushRows) {
        if (flushRows <= 0) throw new IllegalArgumentException("flush rows " + flushRows);
        this.flushRows = flushRows;
        return this;
    }

    /** A message's recorded_at: its kafka_timestamp plus a deterministic delay of 50–499 ms. */
    static Instant recordedAt(long timestampMs, int partition, long offset) {
        long h = mix(DELAY_SEED ^ mix(((long) partition << 48) ^ offset));
        return Instant.ofEpochMilli(timestampMs + 50 + Math.floorMod(h, 450L));
    }

    private static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    /** The committed {@code bench/fixture-shape.json}. */
    public static ShapeProfile committedProfile() {
        URL url = LakeBuilder.class.getClassLoader().getResource(ShapeProfile.RESOURCE);
        if (url == null) throw new IllegalStateException(ShapeProfile.RESOURCE + " not on the test classpath");
        try {
            return ShapeProfile.load(Path.of(url.toURI()));
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Path newWorkDir() {
        try {
            Path root = Files.createDirectories(Path.of("target", "bench-lakes"));
            return Files.createTempDirectory(root, "lakes-");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Writes {@code records} (in order) into a new fresh lake of {@code layout}: L0 with {@code joxette.index.enabled}
     * off (metadata NULL), L1 with it on. Other layouts are built elsewhere.
     */
    public BuiltLake build(Layout layout, String dataset, Supplier<Stream<ConsumerRecord<String, byte[]>>> records) {
        if (layout != Layout.L0 && layout != Layout.L1) {
            throw new UnsupportedOperationException("LakeBuilder builds L0 and L1, not " + layout);
        }
        String name = lakeName(dataset, layout, "fresh");
        String bucket = emptyBucket(name);
        String dataPath = "s3://" + bucket + "/";
        Path catalog = lakeDir(name).resolve(CATALOG_FILE);
        store.apply(LatencyProfile.P0);
        long started = System.nanoTime();
        try (Connection conn = connect(catalog, dataPath)) {
            try (Statement st = conn.createStatement()) {
                st.execute("CALL lake.set_option('data_inlining_row_limit', " + INLINING_ROW_LIMIT + ")");
            }
            SchemaManager.createConfigTables(conn);
            HeadersHelper.registerMacros(conn);
            MessageRouter router = BenchRouting.router(conn, layout == Layout.L1, profile);
            String topic = com.joxette.bench.data.FixtureIndex.load().topic();
            try (Statement st = conn.createStatement()) {
                st.execute(SchemaManager.generalCassetteDdl("lake", "general_" + SchemaManager.normalize(topic), "VARIANT"));
                for (String type : router.routedEntityTypes(topic)) {
                    st.execute(SchemaManager.entityCassetteDdl("lake", "entity_" + type, "VARIANT"));
                }
            }
            Set<String> stamps = new LinkedHashSet<>();
            long newest = Long.MIN_VALUE;
            long rows = 0;
            int thresholdFlushes = 0;
            try (CassetteBatchWriter general = new CassetteBatchWriter(topic, conn,
                         r -> recordedAt(r.timestamp(), r.partition(), r.offset()));
                 EntityCassetteBatchWriter entities = new EntityCassetteBatchWriter(conn,
                         m -> recordedAt(m.timestampMs(), m.partition(), m.offset()));
                 Stream<ConsumerRecord<String, byte[]>> stream = records.get()) {
                Iterator<ConsumerRecord<String, byte[]>> it = stream.iterator();
                List<ConsumerRecord<String, byte[]>> batch = new ArrayList<>(batchSize);
                while (it.hasNext()) {
                    ConsumerRecord<String, byte[]> r = it.next();
                    if (!r.topic().equals(topic)) {
                        throw new IllegalArgumentException("record of topic " + r.topic() + ", the plan is for " + topic);
                    }
                    newest = Math.max(newest, r.timestamp());
                    batch.add(r);
                    if (batch.size() == batchSize) {
                        write(router, topic, batch, general, entities, stamps);
                        rows += batch.size();
                        batch.clear();
                        thresholdFlushes += thresholdFlush(conn);
                    }
                }
                if (!batch.isEmpty()) {
                    write(router, topic, batch, general, entities, stamps);
                    rows += batch.size();
                }
            }
            if (rows == 0) throw new IllegalArgumentException("no records for " + name);
            long inlined = CassetteCatalogStats.inlinedRowCounts(conn).values().stream().mapToLong(Long::longValue).sum();
            inlinedBeforeFlush.put(catalog, inlined);
            flushAndCheck(conn, name);
            TopicIndexPlan plan = router.snapshot().plan(topic);
            log.info("Built {} ({} rows, {} threshold flushes, {} inlined before the final flush) in {} ms", name, rows,
                    thresholdFlushes, inlined, (System.nanoTime() - started) / 1_000_000);
            return new BuiltLake(layout, dataset, "fresh", catalog, dataPath, topic, List.copyOf(stamps), plan,
                    Instant.ofEpochMilli(newest));
        } catch (SQLException e) {
            throw new IllegalStateException("building " + name + " failed", e);
        }
    }

    /** Flushes, as a threshold run does, every table holding more than {@code flushRows} inlined rows; returns how many. */
    private int thresholdFlush(Connection conn) throws SQLException {
        int flushed = 0;
        for (Map.Entry<String, Long> e : CassetteCatalogStats.inlinedRowCounts(conn).entrySet()) {
            if (e.getValue() > flushRows) {
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery(BenchCompactionAccess.flushSql(e.getKey()))) {
                    while (rs.next()) { /* rows_flushed */ }
                }
                flushed++;
            }
        }
        return flushed;
    }

    /** One batch through one routing snapshot, as {@code TopicRecorder.buildWriteBatch} and the writer drain do. */
    private static void write(MessageRouter router, String topic, List<ConsumerRecord<String, byte[]>> batch,
                              CassetteBatchWriter general, EntityCassetteBatchWriter entities, Set<String> stamps)
            throws SQLException {
        MessageRouter.RoutingSnapshot routing = router.snapshot();
        TopicIndexPlan plan = routing.plan(topic);
        boolean indexing = router.indexEnabled() && !plan.isEmpty();
        List<ConsumerRecord<String, byte[]>> generalRows = new ArrayList<>(batch.size());
        List<String> types = new ArrayList<>(batch.size());
        List<IndexedMetadata> metadata = new ArrayList<>(batch.size());
        List<WriteBatch.EntityWriteItem> items = new ArrayList<>(batch.size());
        for (ConsumerRecord<String, byte[]> record : batch) {
            List<KafkaMessage.Header> headers = new ArrayList<>();
            record.headers().forEach(h -> headers.add(new KafkaMessage.Header(h.key(), h.value())));
            KafkaMessage msg = new KafkaMessage(topic, record.partition(), record.offset(), record.timestamp(),
                    record.key(), record.value(), List.copyOf(headers));
            RouteDecision d = routing.route(msg);
            if (d.generalRoute() != null) {
                generalRows.add(record);
                types.add(d.generalRoute().messageType());
                metadata.add(d.metadata());
            }
            if (!d.entityRoutes().isEmpty()) items.add(new WriteBatch.EntityWriteItem(d.entityRoutes(), msg, d.metadata()));
        }
        String schema = indexing ? plan.schema() : null;
        if (indexing) stamps.add(plan.stamp());
        general.writeBatch(generalRows, types, indexing ? metadata : null, schema);
        entities.writeBatch(items, schema);
    }

    /**
     * A compacted copy of {@code fresh}: new catalog directory and bucket ({@code <dataset>-<layout>-compacted}), merged
     * with the production call. The fresh lake's catalog and bucket are left as they were.
     */
    public BuiltLake compactedTwin(BuiltLake fresh) {
        if (!fresh.state().equals("fresh")) throw new IllegalArgumentException("not a fresh lake: " + fresh.state());
        String name = lakeName(fresh.dataset(), fresh.layout(), "compacted");
        String bucket = emptyBucket(name);
        String dataPath = "s3://" + bucket + "/";
        Path catalog = lakeDir(name).resolve(CATALOG_FILE);
        store.apply(LatencyProfile.P0);
        long started = System.nanoTime();
        copyCatalogDir(fresh.catalogFile().getParent(), catalog.getParent());
        store.copyBucket(fresh.bucket(), bucket);
        try {
            repointStoredDataPath(catalog, dataPath);
            try (Connection conn = connect(catalog, dataPath)) {
                requireAllFilesUnder(conn, dataPath, name);
                compact(conn, name, started);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("compacting " + name + " failed", e);
        }
        return new BuiltLake(fresh.layout(), fresh.dataset(), "compacted", catalog, dataPath, fresh.topic(),
                fresh.stamps(), fresh.plan(), fresh.newest());
    }

    /**
     * Compacts {@code fresh} itself with the production merge (then snapshot expiry and cleanup, which delete the merged
     * files from its bucket) and returns it as state {@code compacted}: same catalog file, same bucket. The fresh state
     * is gone afterwards; measure it first.
     */
    public BuiltLake compactInPlace(BuiltLake fresh) {
        if (!fresh.state().equals("fresh")) throw new IllegalArgumentException("not a fresh lake: " + fresh.state());
        String name = lakeName(fresh.dataset(), fresh.layout(), "fresh") + " (in place)";
        store.apply(LatencyProfile.P0);
        try (Connection conn = connect(fresh.catalogFile(), fresh.dataPath())) {
            compact(conn, name, System.nanoTime());
        } catch (SQLException e) {
            throw new IllegalStateException("compacting " + name + " failed", e);
        }
        return new BuiltLake(fresh.layout(), fresh.dataset(), "compacted", fresh.catalogFile(), fresh.dataPath(),
                fresh.topic(), fresh.stamps(), fresh.plan(), fresh.newest());
    }

    /** Production merge of every cassette table, snapshot expiry, cleanup, and the no-inlined-rows check. */
    private static void compact(Connection conn, String name, long started) throws SQLException {
        long before = liveDataFiles(conn);
        long processed = 0;
        for (String table : SchemaManager.listCassetteTableNames(conn)) {
            processed += merge(conn, table);
        }
        try (Statement st = conn.createStatement()) {
            st.execute("CALL ducklake_expire_snapshots('lake', older_than => now())");
            st.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)");
        }
        flushAndCheck(conn, name);
        log.info("Compacted {}: {} -> {} live data files ({} merged) in {} ms", name, before, liveDataFiles(conn),
                processed, (System.nanoTime() - started) / 1_000_000);
    }

    /** Bounded production merge batches until nothing is left to merge (or the production cap), as CompactionService does. */
    private static long merge(Connection conn, String table) throws SQLException {
        String sql = BenchCompactionAccess.mergeSql(table);
        long total = 0;
        for (int batch = 0; batch < BenchCompactionAccess.maxBatchesPerRun(table); batch++) {
            long processed = 0;
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
                while (rs.next()) processed += rs.getLong("files_processed");
            }
            if (processed == 0) break;
            total += processed;
        }
        return total;
    }

    /**
     * A connection on the lake's own config database with the catalog attached as {@code lake} (production form) and an
     * S3 secret for the store's proxied endpoint. One open connection per lake at a time (the config file is locked).
     */
    public Connection open(BuiltLake lake) {
        try {
            return connect(lake.catalogFile(), lake.dataPath());
        } catch (SQLException e) {
            throw new IllegalStateException("cannot open " + lake.catalogFile(), e);
        }
    }

    /** Inlined rows the fresh lake held just before its flush (for showing the flush was not a no-op). */
    long inlinedBeforeFlush(BuiltLake lake) {
        Long n = inlinedBeforeFlush.get(lake.catalogFile());
        if (n == null) throw new IllegalArgumentException("not built here as fresh: " + lake.catalogFile());
        return n;
    }

    // ---- helpers ----

    private Connection connect(Path catalog, String dataPath) throws SQLException {
        Connection conn = DriverManager.getConnection("jdbc:duckdb:" + BuiltLake.configFileOf(catalog));
        try (Statement st = conn.createStatement()) {
            st.execute("INSTALL ducklake");
            st.execute("LOAD ducklake");
            st.execute("INSTALL httpfs");
            st.execute("LOAD httpfs");
            st.execute(store.duckdbSecretSql(SECRET));
            st.execute("ATTACH 'ducklake:" + catalog.toString().replace("'", "''") + "' AS lake (DATA_PATH '" + dataPath
                    + "', OVERRIDE_DATA_PATH TRUE, AUTOMATIC_MIGRATION FALSE)");
        } catch (SQLException e) {
            conn.close();
            throw e;
        }
        return conn;
    }

    /** Flushes every table's inlined rows to Parquet and fails if any table still holds one. */
    private static void flushAndCheck(Connection conn, String name) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("CALL ducklake_flush_inlined_data('lake')");
        }
        Map<String, Long> left = CassetteCatalogStats.inlinedRowCounts(conn);
        if (left.values().stream().anyMatch(n -> n > 0)) {
            throw new IllegalStateException(name + ": rows still inlined after the flush: " + left);
        }
    }

    /** Rewrites the copy's stored {@code data_path} so the copy describes its own bucket even when attached without override. */
    private static void repointStoredDataPath(Path catalog, String dataPath) throws SQLException {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = c.createStatement()) {
            st.execute("ATTACH '" + catalog.toString().replace("'", "''") + "' AS meta");
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE meta.ducklake_metadata SET value = ? WHERE key = 'data_path' AND scope IS NULL")) {
                ps.setString(1, dataPath);
                if (ps.executeUpdate() != 1) {
                    throw new IllegalStateException("the copied catalog has no single global data_path: " + catalog);
                }
            }
            st.execute("DETACH meta");
        }
    }

    /** The re-pointing guard: every live data file must resolve under {@code dataPath} before anything is merged or deleted. */
    private static void requireAllFilesUnder(Connection conn, String dataPath, String name) throws SQLException {
        for (String table : SchemaManager.listCassetteTableNames(conn)) {
            try (PreparedStatement ps = conn.prepareStatement("SELECT data_file FROM ducklake_list_files('lake', ?)")) {
                ps.setString(1, table);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String path = rs.getString(1);
                        if (!path.startsWith(dataPath)) {
                            throw new IllegalStateException(name + ": " + table + " file " + path
                                    + " does not resolve under " + dataPath + "; refusing to compact");
                        }
                    }
                }
            }
        }
    }

    private static long liveDataFiles(Connection conn) throws SQLException {
        return CassetteCatalogStats.dataFileCounts(conn).values().stream().mapToLong(Long::longValue).sum();
    }

    private static void copyCatalogDir(Path from, Path to) {
        try (Stream<Path> files = Files.list(from)) {
            for (Path f : files.toList()) {
                Files.copy(f, to.resolve(f.getFileName()), StandardCopyOption.COPY_ATTRIBUTES);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private String emptyBucket(String name) {
        store.createBucket(name);
        if (!store.listKeys(name).isEmpty()) {
            throw new IllegalStateException("bucket " + name + " already holds objects; use a fresh store or dataset name");
        }
        return name;
    }

    private Path lakeDir(String name) {
        Path dir = workDir.resolve(name);
        if (Files.exists(dir)) throw new IllegalStateException(dir + " exists");
        try {
            return Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** {@code <dataset>-<layout>-<state>}, lowercased, S3 bucket-name safe. */
    static String lakeName(String dataset, Layout layout, String state) {
        String name = (dataset + "-" + layout + "-" + state).toLowerCase().replaceAll("[^a-z0-9-]", "-");
        if (name.length() > 63) throw new IllegalArgumentException("lake name too long: " + name);
        return name;
    }
}
