package com.joxette.replay;

import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.InlinedFlusher;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.DuckDbSession;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.RecordingCoordinator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.time.Instant;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import software.amazon.awssdk.core.exception.SdkException;

import static com.joxette.replay.TopicReplayService.normalizeTopicName;

/**
 * Cassette lifecycle operations: statistics, compaction, truncation,
 * GDPR entity deletion, and snapshot management.
 *
 * <h2>Snapshot implementation</h2>
 * <p>Snapshots use DuckDB's {@code EXPORT DATABASE} / {@code IMPORT DATABASE}
 * commands, which serialise all tables to Parquet files plus a {@code schema.sql}
 * inside a named directory under {@code <catalog-parent>/snapshots/}.  Snapshot
 * metadata is tracked in {@code lake.snapshots}.
 *
 * <p><strong>Restore note:</strong> {@code IMPORT DATABASE} re-creates all
 * tables from the Parquet export.  Existing tables with the same names are
 * replaced.  The operation is performed while the DuckDB connection is held,
 * so no other in-flight queries should be running concurrently; callers should
 * stop recording before restoring.
 */
@Service
public class CassetteLifecycleService implements org.springframework.context.ApplicationEventPublisherAware {

    private static final Logger log = LoggerFactory.getLogger(CassetteLifecycleService.class);

    /** Allowed characters in a snapshot name — no slashes, no SQL meta-characters. */
    private static final Pattern SNAPSHOT_NAME = Pattern.compile("[a-zA-Z0-9_-]+");

    private final Connection duckDB;
    /** Wraps {@link #duckDB}; same monitor, so it nests inside {@code synchronized(duckDB)}. */
    private final DuckDbSession session;
    private final Path snapshotsBase;
    /** Object-storage root, e.g. {@code s3://joxette-data/} — used for DuckLake DATA_PATH. */
    private final String objectStoragePath;
    private final ConfigRepository configRepo;
    private final JoxetteProperties properties;
    private final S3Client s3Client;
    private final RecordingCoordinator recordingCoordinator;
    private final ObjectMapper objectMapper;
    /** Keeps whole-table rewrites apart from compaction, which runs on its own connection. */
    private final CompactionLockManager compactionLocks;
    /** Every inlined flush here goes through it, so a held table lock is never flushed under. */
    private volatile InlinedFlusher inlinedFlusher;

    /** The process's shared flusher (paused fallback, {@code InlinedFlusherConfig}); tests keep their own. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setInlinedFlusher(InlinedFlusher flusher) {
        if (flusher != null) this.inlinedFlusher = flusher;
    }
    /** Entity truncate with the general rows' index scrub (spec 8.3). */
    private final EntityIndexScrubService indexScrub;
    /** Runs GDPR erasure's lake work on its drain VT, between recorder writes. */
    private final DuckLakeWriteChannel writeChannel;
    /** Spec 11.7/11.8 deletion ledger; optional so unit tests without it keep their constructor. */
    private com.joxette.erasure.ErasureLedger erasureLedger;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setErasureLedger(com.joxette.erasure.ErasureLedger erasureLedger) {
        this.erasureLedger = erasureLedger;
    }

    /** Tells caches of the type's rows (SOL preview pages) when a GDPR delete ends; null without Spring. */
    private volatile org.springframework.context.ApplicationEventPublisher events;

    @Override
    public void setApplicationEventPublisher(org.springframework.context.ApplicationEventPublisher events) {
        this.events = events;
    }

    public CassetteLifecycleService(Connection duckDB, JoxetteProperties properties,
                                    ConfigRepository configRepo, Optional<S3Client> s3Client,
                                    @Lazy RecordingCoordinator recordingCoordinator, ObjectMapper objectMapper,
                                    CompactionLockManager compactionLocks, DuckLakeWriteChannel writeChannel,
                                    EntityIndexScrubService indexScrub) {
        this.duckDB               = duckDB;
        this.writeChannel         = writeChannel;
        this.compactionLocks      = compactionLocks;
        this.inlinedFlusher       = new InlinedFlusher(compactionLocks);
        this.indexScrub           = indexScrub;
        this.session              = new DuckDbSession(duckDB);
        this.configRepo           = configRepo;
        this.properties           = properties;
        this.s3Client             = s3Client.orElse(null);
        this.objectStoragePath    = properties.getCatalog().getObjectStoragePath();
        this.recordingCoordinator = recordingCoordinator;
        this.objectMapper         = objectMapper;
        Duration wait = properties.getErasure() == null ? null : properties.getErasure().getRequestWait();
        this.requestWait          = wait != null ? wait : DEFAULT_REQUEST_WAIT;
        Path catalogPath = Path.of(properties.getCatalog().getPath());
        Path parent = catalogPath.getParent();
        this.snapshotsBase = (parent != null ? parent : Path.of(".")).resolve("snapshots");
    }

    // -------------------------------------------------------------------------
    // Statistics
    // -------------------------------------------------------------------------

    /**
     * Returns row count and size in bytes for the given topic's general
     * cassette table ({@code lake.main.general_{topic}}).
     */
    public CassetteStats getTopicCassetteStats(String topic) throws SQLException {
        String tableName = "general_" + normalizeTopicName(topic);
        String qualifiedTable = "lake.main." + tableName;
        long rowCount;
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + qualifiedTable)) {
                rowCount = rs.next() ? rs.getLong(1) : 0;
            }
        }
        TableSize size = tableSize(tableName, qualifiedTable, rowCount);
        return new CassetteStats(topic, qualifiedTable, rowCount, size.estimatedBytes(), size.flushedBytes(),
                size.inlinedRows());
    }

    /** A cassette table's size: Parquet bytes, inlined rows, and the estimate over both. */
    record TableSize(long estimatedBytes, long flushedBytes, long inlinedRows) {}

    /**
     * Size of one cassette table. Parquet bytes come from {@code ducklake_list_files}; rows still
     * inlined in the catalog have no file, so they are priced at the Parquet bytes per flushed row,
     * or, when nothing is flushed yet, at their raw key + value length.
     *
     * <p>Never {@code duckdb_tables().estimated_size}: that is an estimated row count, not bytes.
     */
    private TableSize tableSize(String tableName, String qualifiedTable, long rowCount) throws SQLException {
        long flushed = flushedTableBytes(tableName);
        long inlined;
        synchronized (duckDB) {
            inlined = com.joxette.compaction.CassetteCatalogStats.inlinedRowCount(duckDB, tableName);
        }
        long estimated = estimateTableBytes(flushed, rowCount, inlined, () -> rawPayloadBytes(qualifiedTable));
        return new TableSize(estimated, flushed, inlined);
    }

    /**
     * Parquet bytes plus an estimate for the {@code inlinedRows} that are not in Parquet yet.
     * {@code rawInlinedBytes} is only asked for when no row has been flushed, i.e. the table is all inlined.
     */
    static long estimateTableBytes(long flushedBytes, long rowCount, long inlinedRows,
                                   SqlLongSupplier rawInlinedBytes) throws SQLException {
        if (inlinedRows <= 0) return flushedBytes;
        long flushedRows = rowCount - inlinedRows;
        if (flushedBytes > 0 && flushedRows > 0) {
            return flushedBytes + Math.round((double) flushedBytes / flushedRows * inlinedRows);
        }
        if (flushedBytes > 0) return flushedBytes;   // counts skewed by deletes: Parquet is all we know
        return rawInlinedBytes.get();
    }

    @FunctionalInterface
    interface SqlLongSupplier {
        long get() throws SQLException;
    }

    /** Raw key + value bytes of every row of a table (used only while the whole table is inlined, so it is small). */
    private long rawPayloadBytes(String qualifiedTable) throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COALESCE(SUM(COALESCE(octet_length(kafka_value), 0)"
                         + " + COALESCE(octet_length(kafka_key), 0)), 0) FROM " + qualifiedTable)) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }

    /**
     * Sums {@code ducklake_list_files}'s {@code data_file_size_bytes} for one
     * cassette table: bytes actually flushed to Parquet in object storage.
     */
    private long flushedTableBytes(String tableName) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT COALESCE(SUM(data_file_size_bytes), 0) FROM ducklake_list_files('lake', ?)")) {
                ps.setString(1, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? rs.getLong(1) : 0;
                }
            }
        }
    }

    /**
     * Returns per-bucket row counts and proportional size estimates for the given
     * entity type's cassette table ({@code lake.main.entity_{entityType}}).
     *
     * <p>Row counts are exact; per-bucket sizes are the table's size in bytes
     * distributed by row count, so they are approximate.
     */
    public EntityStorageStats getEntityTypeStorageStats(String entityType) throws SQLException {
        com.joxette.db.SchemaManager.validateEntityType(entityType);
        String tableName = "entity_" + entityType;
        String qualifiedTable = "lake.main." + tableName;

        Map<Integer, Long> bucketRows = new LinkedHashMap<>();

        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT bucket, COUNT(*) AS row_count FROM " + qualifiedTable +
                         " GROUP BY bucket ORDER BY bucket")) {
                while (rs.next()) {
                    bucketRows.put(rs.getInt("bucket"), rs.getLong("row_count"));
                }
            }
        }

        long totalRows = bucketRows.values().stream().mapToLong(Long::longValue).sum();
        TableSize tableSize = tableSize(tableName, qualifiedTable, totalRows);
        final long total = totalRows;
        final long size  = tableSize.estimatedBytes();

        List<EntityStorageStats.BucketStats> buckets = bucketRows.entrySet().stream()
                .map(e -> new EntityStorageStats.BucketStats(
                        e.getKey(),
                        e.getValue(),
                        total > 0 ? (size * e.getValue() / total) : 0L))
                .toList();

        return new EntityStorageStats(entityType, qualifiedTable, totalRows, tableSize.estimatedBytes(),
                tableSize.flushedBytes(), tableSize.inlinedRows(), buckets);
    }

    // -------------------------------------------------------------------------
    // Compaction
    // -------------------------------------------------------------------------

    /**
     * Flushes the topic's inlined general-cassette rows to Parquet on object storage, then
     * issues a DuckDB CHECKPOINT to persist catalog metadata to disk.
     *
     * <p>Only {@code general_<topic>} is flushed ({@code ducklake_flush_inlined_data} with
     * {@code table_name =>}), through {@link InlinedFlusher} under the table's compaction lock: while
     * another operation holds it the table is skipped and its rows stay inlined (readable) until a later
     * flush. Without a flush, data stays inlined in the catalog and never appears as objects in the bucket.
     */
    public void compactTopicCassette(String topic) throws SQLException {
        String table = "general_" + normalizeTopicName(topic);
        boolean exists;
        synchronized (duckDB) {
            try {
                exists = lakeTableExists(duckDB, table);
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "compactTopicCassette: table check");
                throw e;
            }
        }
        if (!exists) {
            log.info("compactTopicCassette: table lake.main.{} not found, nothing to flush", table);
        } else {
            // A flush failure is logged and rolled back by the flusher; fall through to CHECKPOINT.
            inlinedFlusher.flush(duckDB, List.of(table));
        }
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                st.execute("CHECKPOINT");
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "compactTopicCassette: CHECKPOINT");
                throw e;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Truncation
    // -------------------------------------------------------------------------

    /**
     * Deletes all rows for {@code topic} from its general cassette table
     * ({@code lake.main.general_{topic}}).
     *
     * @return number of rows deleted
     */
    public long truncateTopicCassette(String topic) throws SQLException {
        String tableName = "general_" + normalizeTopicName(topic);
        String qualifiedTable = "lake.main." + tableName;
        log.info("Truncating general cassette for topic '{}'", topic);
        return excludingCompaction(CompactionLockManager.targetForLakeTable(tableName).orElseThrow(), conn -> {
            synchronized (duckDB) {
                try (Statement st = duckDB.createStatement()) {
                    // DELETE FROM with no WHERE clause truncates the entire table.
                    long deleted = st.executeUpdate("DELETE FROM " + qualifiedTable);
                    log.info("Truncated general cassette for topic '{}': {} rows deleted", topic, deleted);
                    return deleted;
                }
            }
        });
    }

    /**
     * Deletes all rows from the entity cassette table
     * ({@code lake.main.entity_{entityType}}). Spec 8.3: the general rows naming the type get {@code metadata = NULL} in
     * the same transaction ({@link EntityIndexScrubService#truncateEntityCassette}), on its own connection, under
     * compaction's locks for the entity type and those general tables (409 when one is busy or the commit keeps
     * conflicting).
     *
     * <p>Spec 11.8: the truncation watermark (taken before the delete) is written to the deletion ledger after the delete
     * committed, while the truncate still holds its locks, so a re-route chunk can't take them in between and miss the
     * watermark; if that write fails the request answers 503 {@code reason: "truncation-not-recorded"} and is repeated.
     *
     * @return number of rows deleted
     */
    public long truncateEntityCassette(String entityType) throws SQLException {
        log.info("Truncating entity cassette for type '{}'", entityType);
        com.joxette.db.SchemaManager.validateEntityType(entityType);
        List<String> mappedTopics = configRepo.listSources(entityType).stream()
                .map(com.joxette.management.EntitySourceConfig::topic).toList();
        // taken BEFORE the delete: rows recorded while it runs survive it and must stay above the watermark
        Instant truncatedAt = Instant.now();
        Exception[] notRecorded = {null};
        // Spec 11.8: the watermark is written after the delete committed, still under the truncate's locks (a re-route
        // chunk taking them in between would miss it and re-insert truncated rows); a repeat deletes nothing more and
        // writes it.
        long deleted = indexScrub.truncateEntityCassette(entityType, mappedTopics, () -> {
            if (erasureLedger == null) return;
            try {
                if (erasureLedger.recordTruncation(entityType, truncatedAt) == 0) {
                    log.warn("Entity cassette '{}' was truncated but has no entity_type_configs row: no truncation "
                            + "watermark was written", entityType);
                }
            } catch (SQLException | RuntimeException e) {
                notRecorded[0] = e;   // reported below, with the deleted row count
            }
        });
        if (notRecorded[0] != null) {
            throw new com.joxette.api.error.UpstreamUnavailableException("Entity cassette '" + entityType
                    + "' was truncated (" + deleted + " rows) but its truncation watermark could not be recorded; "
                    + "repeat the truncate", notRecorded[0]).withReason("truncation-not-recorded");
        }
        return deleted;
    }

    // -------------------------------------------------------------------------
    // GDPR entity deletion
    // -------------------------------------------------------------------------

    /** Attempts of the lake transaction (scrub + delete) before a commit conflict is given up on (409). */
    static final int ERASE_COMMIT_ATTEMPTS = 5;
    private static final long ERASE_RETRY_BASE_DELAY_MS = 100;
    /**
     * Default of {@code joxette.erasure.request-wait}: how long one erasure request waits, in all, for its lake work on
     * the write channel (queue wait included). Below the 60 s idle timeout of common proxies.
     */
    static final Duration DEFAULT_REQUEST_WAIT = Duration.ofSeconds(45);
    /** {@code Retry-After} of the busy answers the UI repeats ({@code maintenance-busy}, {@code erasure-running}, {@code table-locked}). */
    static final Duration RETRY_AFTER = Duration.ofSeconds(5);
    private volatile Duration requestWait;

    /** Test seam: the whole request's wait for its queued erasure work ({@code joxette.erasure.request-wait}). */
    void setEraseTimeout(Duration timeout) {
        this.requestWait = timeout;
    }

    /** Test seam: runs first inside each piece of erasure work, once it has started on the drain. */
    private volatile Runnable drainWorkHook;

    void setDrainWorkHook(Runnable hook) {
        this.drainWorkHook = hook;
    }

    /**
     * Removes all occurrences of an entity from its type cassette and from the
     * known-entities registry (right-to-erasure / GDPR deletion).
     *
     * <p>No statement on the entity table is pruned to the id's bucket: an erasure must remove every row of the id,
     * including rows written under an earlier bucket count, so it doesn't rely on the bucket invariant replay uses.
     *
     * <p>Spec 8.3 (metadata index): the general rows of the deleted entity rows can carry the erased id in
     * {@code metadata.entities}, and the timeline answers indexed rows from there. Only topics with a written stamp
     * ({@link com.joxette.index.IndexedTopics}) can: a reload with {@code joxette.index.enabled} marks a stamp written
     * before any row carries it; stamps registered while the index is off are never written.
     * <ol>
     *   <li>First, on the scrub service's own {@code duplicate()} ({@link EntityIndexScrubService#eraseUnlessIndexed}):
     *       if no topic of the id's rows has a written stamp and a general table (always, while the index has never
     *       been enabled), the entity rows are deleted there, with its commit-conflict retry. The drain isn't used and no
     *       general table is locked.</li>
     *   <li>Otherwise, in ONE DuckLake transaction, every general row of those topics at a
     *       {@code (topic, kafka_partition, kafka_offset)} of the entity's rows gets {@code metadata = NULL} (see
     *       {@link #scrubGeneralMetadata}) and the entity rows are deleted: either the id is gone from both or nothing
     *       changed and the request fails. Scrubbed rows fall back to decoding, whose probes no longer find the id; the
     *       other ids and fields in their metadata are lost to the index, not to the data.</li>
     * </ol>
     * The second step runs on the write channel's drain VT ({@link DuckLakeWriteChannel#submitMaintenance}), between
     * two batch writes and on the drain's own connection: no append of this process can commit meanwhile, so neither
     * side loses a commit race, and the shared connection's monitor is never held across it. It blocks every recorder
     * while it runs. Other processes sharing the catalog (and this process's compaction / retention connections) can
     * still conflict, so a "Transaction conflict" is retried ({@link #ERASE_COMMIT_ATTEMPTS}, then 409, nothing
     * changed). When the first step kept losing commit races (back-to-back appends), the erasure also takes the drain,
     * finding the tables to scrub there.
     *
     * <p>The request has one deadline, {@code joxette.erasure.request-wait} (default 45 s) from its start, shared by
     * every piece it queues. A piece that hasn't started by then is withdrawn and the request fails with 503
     * {@code reason: "maintenance-busy"} (nothing changed). One that is running runs to completion and its compaction
     * locks are released when it finishes; the request fails with 503 {@code reason: "erasure-running"}, and repeating it
     * (idempotent) confirms the erasure and deletes {@code known_entities}. A compaction lock held by someone else (a
     * merge, or a previous attempt's still-running work) is 409 {@code reason: "table-locked"}. These three answers carry
     * {@code Retry-After: 5}; the UI repeats the request on them for up to 3 minutes.
     *
     * <p>{@code known_entities} lives in the main database and DuckDB lets one transaction write to only one attached
     * database, so it is deleted after the lake commit, on the shared connection.
     *
     * <p>Compaction's lock is taken for the entity type and for every general table the scrub rewrites (409 if a merge
     * holds one); the scrub refuses (409) a general table it holds no lock for.
     *
     * <p>Spec 11.7: the erasure is recorded in the deletion ledger (a keyed digest, never the id) before any compaction
     * lock is taken; if it can't be, the request answers 503 {@code reason: "erasure-not-recorded"} and deletes nothing.
     *
     * @return total number of rows deleted across both tables (scrubbed general rows are not counted)
     */
    public long deleteEntityFromCassette(String entityType, String entityId) throws SQLException {
        com.joxette.db.SchemaManager.validateEntityType(entityType);
        long deadline = System.nanoTime() + requestWait.toNanos();
        // never the id: an erasure must not leave the erased id in the logs
        log.info("GDPR delete: removing an entity of type='{}' from cassette and known_entities", entityType);
        // Spec 11.7: the ledger row goes first, before any lock: a failed delete then only blocks re-creation of an id
        // someone asked to erase, and the (idempotent) request is repeated anyway.
        if (erasureLedger != null) {
            try {
                erasureLedger.recordErasure(entityType, entityId);
            } catch (SQLException | RuntimeException e) {
                throw new com.joxette.api.error.UpstreamUnavailableException("The erasure of an entity_" + entityType
                        + " id could not be recorded in the deletion ledger; nothing was deleted. Repeat the request", e)
                        .withReason("erasure-not-recorded");
            }
        }
        String entityTarget = CompactionLockManager.targetForEntityType(entityType);
        if (!compactionLocks.tryAcquireExclusive(entityTarget)) {
            throw tableLocked(entityTarget);
        }
        List<String> held = new ArrayList<>(List.of(entityTarget));
        boolean[] releaseLater = {false};
        try {
            EntityIndexScrubService.Erasure first = indexScrub.eraseUnlessIndexed(entityType, entityId);
            long rows;
            if (first.done()) {
                rows = first.deleted();
                log.info("GDPR delete: type='{}' — {} entity row(s) deleted (no topic with a written stamp to scrub)", entityType, rows);
            } else {
                Set<String> tables = first.conflicted()
                        ? Set.copyOf(onDrain("GDPR delete: general tables of an entity_" + entityType + " id",
                                conn -> EntityIndexScrubService.generalTablesToScrub(conn, entityType, entityId),
                                held, releaseLater, deadline))
                        : Set.copyOf(first.tablesToScrub());
                for (String table : tables) {
                    String target = CompactionLockManager.targetForLakeTable(table).orElseThrow();
                    if (!compactionLocks.tryAcquireExclusive(target)) {
                        throw tableLocked(target);
                    }
                    held.add(target);
                }
                rows = eraseFromLake(entityType, entityId, tables, held, releaseLater, deadline);
            }
            synchronized (duckDB) {
                // known_entities is plain DuckDB (main schema), not DuckLake
                try (PreparedStatement ps = duckDB.prepareStatement(
                        "DELETE FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
                    ps.setString(1, entityType);
                    ps.setString(2, entityId);
                    rows += ps.executeUpdate();
                }
            }
            log.info("GDPR delete complete: type='{}' — {} total rows removed", entityType, rows);
            return rows;
        } finally {
            if (!releaseLater[0]) held.forEach(compactionLocks::releaseExclusive);
            // successful or not: a failed or still-running erasure may commit (its repeat publishes again)
            com.joxette.erasure.EntityRowsRemoved.publish(events, entityType);
        }
    }

    /** The scrub and the entity delete in one lake transaction on the drain VT, retried on a commit conflict. */
    private long eraseFromLake(String entityType, String entityId, Set<String> lockedTables, List<String> held,
                               boolean[] releaseLater, long deadline) throws SQLException {
        for (int attempt = 1; ; attempt++) {
            try {
                long[] counts = onDrain("GDPR delete of an entity_" + entityType + " id", conn -> {
                    long[] c = new long[2];
                    new DuckDbSession(conn).inTransaction("GDPR delete of an entity_" + entityType + " id", tx -> {
                        c[0] = scrubGeneralMetadata(tx, entityType, entityId, lockedTables);
                        try (PreparedStatement ps = tx.prepareStatement(
                                "DELETE FROM lake.main.entity_" + entityType + " WHERE entity_id = ?")) {
                            ps.setString(1, entityId);
                            c[1] = ps.executeUpdate();
                        }
                    });
                    return c;
                }, held, releaseLater, deadline);
                log.info("GDPR delete: type='{}' — {} entity row(s) deleted, index metadata cleared on {} general row(s)",
                        entityType, counts[1], counts[0]);
                return counts[1];
            } catch (SQLException e) {
                if (!com.joxette.db.DuckDbErrors.isCommitConflict(e)) throw e;
                if (attempt >= ERASE_COMMIT_ATTEMPTS) {
                    throw new com.joxette.api.error.ConflictException(("GDPR delete of an entity of type '%s' kept "
                            + "conflicting with concurrent writes after %d attempts; retry later").formatted(
                            entityType, attempt));
                }
                long delay = ERASE_RETRY_BASE_DELAY_MS << (attempt - 1);
                log.info("GDPR delete: type='{}' conflicted with a concurrent write (attempt {}/{}), retrying in {} ms",
                        entityType, attempt, ERASE_COMMIT_ATTEMPTS, delay);
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    /** Runs compaction-lock releases off the thread that completes a drain task (the drain VT must not wait on them). */
    private static final java.util.concurrent.Executor LOCK_RELEASE =
            command -> Thread.ofVirtual().name("joxette-lock-release").start(command);

    /** 409 {@code table-locked}: a compaction lock the erasure needs is held; the UI repeats the request. */
    private static com.joxette.api.error.JoxetteException tableLocked(String target) {
        return com.joxette.api.error.ConflictException.compactionInProgress(target).withReason("table-locked")
                .withRetryAfter(RETRY_AFTER);
    }

    private static com.joxette.api.error.JoxetteException busy(String detail, String reason) {
        return new com.joxette.api.error.UpstreamUnavailableException(detail).withReason(reason)
                .withRetryAfter(RETRY_AFTER);
    }

    /**
     * Runs {@code work} on the write channel's drain VT and waits until the request's {@code deadline}
     * ({@link System#nanoTime()}). Then a task that hasn't started is withdrawn (503 {@code maintenance-busy}); a running
     * one keeps going and {@code held} is released when it ends (so the request's own release is skipped through
     * {@code releaseLater}; 503 {@code erasure-running}).
     */
    private <T> T onDrain(String description, DuckDbSession.SqlQuery<T> work, List<String> held,
                          boolean[] releaseLater, long deadline) throws SQLException {
        if (deadline - System.nanoTime() <= 0) {
            // no time left (the steps before took it): don't queue work the request can't wait for
            throw busy(("%s did not start within %d s (the write channel is busy); nothing was changed, retry later")
                    .formatted(description, requestWait.toSeconds()), "maintenance-busy");
        }
        DuckLakeWriteChannel.MaintenanceTask<T> task;
        try {
            task = writeChannel.submitMaintenance(description, conn -> {
                Runnable hook = drainWorkHook;
                if (hook != null) hook.run();
                return work.run(conn);
            });
        } catch (InterruptedException e) {
            // interrupted before the work was queued: it was withdrawn, so this answers like an interrupted wait for
            // work that never started
            Thread.currentThread().interrupt();
            throw busy(("%s was interrupted before it started; nothing was changed, retry later").formatted(description),
                    "maintenance-busy");
        } catch (IllegalStateException e) {
            throw com.joxette.api.error.UpstreamUnavailableException.database(description + ": write channel stopped", e);
        }
        catch (java.util.concurrent.RejectedExecutionException e) {
            throw new com.joxette.api.error.UpstreamUnavailableException(description
                    + ": the write channel's maintenance queue is full; nothing was changed, retry later", e)
                    .withReason("maintenance-busy").withRetryAfter(RETRY_AFTER);
        }
        try {
            return task.result().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException | TimeoutException e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            if (task.cancelIfNotStarted()) {
                throw busy(("%s did not start within %d s (the write channel is busy); nothing was changed, retry "
                        + "later").formatted(description, requestWait.toSeconds()), "maintenance-busy");
            }
            // Running: it completes on its own; keep compaction off its tables until then. The release takes the
            // shared connection's monitor, so it runs on its own VT, not on the drain that completes the task.
            releaseLater[0] = true;
            List<String> locks = List.copyOf(held);
            task.result().whenCompleteAsync((r, t) -> locks.forEach(compactionLocks::releaseExclusive), LOCK_RELEASE);
            throw busy(("%s is still running after %d s; it will complete, repeat the request to confirm")
                    .formatted(description, requestWait.toSeconds()), "erasure-running");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof SQLException se) throw se;
            if (cause instanceof RuntimeException re) throw re;
            if (cause instanceof Error err) throw err;
            throw new SQLException(description + " failed", cause);
        }
    }

    private static boolean lakeTableExists(Connection conn, String table) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM duckdb_tables()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ?")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * Sets {@code metadata = NULL} on every general row at a {@code (topic, kafka_partition, kafka_offset)} of the
     * entity's rows, all copies of a redelivered message included, for the entity's topics that have a stamp (read after
     * the lake, see {@link com.joxette.index.IndexedTopics}; a topic without a written stamp has no row carrying metadata). Each
     * topic's update is bounded by that topic's entity rows' {@code kafka_timestamp} range (a message's general and
     * entity rows share it), so DuckLake skips files outside it, and touches only rows that still have metadata. Topics without a general table are skipped; a
     * general table outside {@code lockedTables} (it appeared, or its topic was stamped, after the locks were taken) is
     * refused with a 409, so nothing is ever rewritten without compaction's lock. The table name is the normalized topic
     * ({@code [a-z0-9_]}); the id, topic and bounds are bound. Runs inside the caller's transaction, before the
     * entity rows are deleted.
     *
     * @return general rows scrubbed
     */
    static long scrubGeneralMetadata(Connection conn, String entityType, String entityId, Set<String> lockedTables)
            throws SQLException {
        com.joxette.db.SchemaManager.validateEntityType(entityType);
        String entityTable = "lake.main.entity_" + entityType;
        List<Object[]> ranges = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT topic, min(kafka_timestamp), max(kafka_timestamp) FROM "
                + entityTable + " WHERE entity_id = ? GROUP BY topic ORDER BY topic")) {
            ps.setString(1, entityId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ranges.add(new Object[]{rs.getString(1), rs.getObject(2, OffsetDateTime.class),
                            rs.getObject(3, OffsetDateTime.class)});
                }
            }
        }
        Set<String> stamped = com.joxette.index.IndexedTopics.stampedTopics(conn);
        long scrubbed = 0;
        for (Object[] range : ranges) {
            String topic = (String) range[0];
            if (!stamped.contains(topic)) continue;
            String table = "general_" + normalizeTopicName(topic);
            if (!lockedTables.contains(table)) {
                if (!lakeTableExists(conn, table)) continue;
                throw new com.joxette.api.error.ConflictException(("GDPR delete: general table for topic '%s' appeared "
                        + "while the delete was starting; retry").formatted(topic));
            }
            try (PreparedStatement ps = conn.prepareStatement("UPDATE lake.main." + table + " g SET metadata = NULL"
                    + com.joxette.db.SchemaManager.clearIxStampAssignment(conn, table)
                    + " FROM (SELECT DISTINCT kafka_partition, kafka_offset FROM " + entityTable
                    + " WHERE entity_id = ? AND topic = ?) x"
                    + " WHERE g.kafka_partition = x.kafka_partition AND g.kafka_offset = x.kafka_offset"
                    + " AND g.kafka_timestamp BETWEEN ? AND ? AND g.metadata IS NOT NULL")) {
                ps.setString(1, entityId);
                ps.setString(2, topic);
                ps.setObject(3, range[1]);
                ps.setObject(4, range[2]);
                scrubbed += ps.executeUpdate();
            }
        }
        return scrubbed;
    }

    /**
     * Runs {@code body} holding compaction's lock for {@code target}, refusing with 409
     * if compaction currently holds it. Compaction runs on its own connection, so
     * {@code synchronized(duckDB)} alone no longer keeps a whole-table rewrite from
     * racing an in-flight merge.
     */
    private <T> T excludingCompaction(String target, DuckDbSession.SqlQuery<T> body) throws SQLException {
        if (!compactionLocks.tryAcquireExclusive(target)) {
            throw com.joxette.api.error.ConflictException.compactionInProgress(target);
        }
        try {
            return body.run(duckDB);
        } finally {
            compactionLocks.releaseExclusive(target);
        }
    }

    // -------------------------------------------------------------------------
    // Snapshots
    // -------------------------------------------------------------------------

    /**
     * Creates a named DuckDB {@code EXPORT DATABASE} snapshot and records its
     * metadata in {@code lake.snapshots}.
     *
     * @param name must match {@code [a-zA-Z0-9_-]+}
     */
    public SnapshotInfo createSnapshot(String name) throws SQLException {
        validateSnapshotName(name);
        Path snapshotDir = snapshotsBase.resolve(name);
        if (Files.exists(snapshotDir)) {
            throw com.joxette.api.error.ConflictException.snapshotAlreadyExists(name);
        }
        try {
            Files.createDirectories(snapshotsBase);
        } catch (IOException e) {
            throw com.joxette.api.error.UpstreamUnavailableException.objectStore(
                    "Cannot create snapshots directory: " + snapshotsBase, e);
        }
        log.info("Creating snapshot '{}' at {}", name, snapshotDir);
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                // Path is validated to contain only [a-zA-Z0-9_/-] — no SQL injection risk.
                st.execute("EXPORT DATABASE '" + snapshotDir + "'");
            }
            // EXPORT DATABASE only covers the main catalog. Cassette tables live in the
            // attached 'lake' catalog — export each one as a separate Parquet file.
            Map<String, Long> rowCounts = exportLakeTables(snapshotDir);
            long sizeBytes = directorySize(snapshotDir);
            String rowCountsJson = serializeRowCounts(rowCounts);
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO snapshots (name, created_at, size_bytes, row_counts)
                    VALUES (?, now(), ?, ?)
                    ON CONFLICT (name) DO UPDATE SET created_at = now(), size_bytes = excluded.size_bytes,
                        row_counts = excluded.row_counts
                    """)) {
                ps.setString(1, name);
                ps.setLong(2, sizeBytes);
                ps.setString(3, rowCountsJson);
                ps.executeUpdate();
            }
            log.info("Snapshot '{}' created: {} bytes, {} lake table(s)", name, sizeBytes, rowCounts.size());
            return new SnapshotInfo(name, Instant.now(), sizeBytes);
        }
    }

    private String serializeRowCounts(Map<String, Long> rowCounts) {
        try {
            return objectMapper.writeValueAsString(rowCounts);
        } catch (JacksonException e) {
            log.warn("Could not serialise snapshot row counts ({}); restore verification will be skipped", e.getMessage());
            return null;
        }
    }

    /** Returns all known snapshots, newest first. */
    public List<SnapshotInfo> listSnapshots() throws SQLException {
        List<SnapshotInfo> result = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT name, created_at, size_bytes FROM snapshots ORDER BY created_at DESC")) {
                while (rs.next()) {
                    Instant createdAt = rs.getTimestamp("created_at").toInstant();
                    result.add(new SnapshotInfo(rs.getString("name"), createdAt, rs.getLong("size_bytes")));
                }
            }
        }
        return result;
    }

    /**
     * Restores the database from a named snapshot via {@code IMPORT DATABASE}.
     * All existing tables in the export are replaced, except the deletion ledger and the re-route jobs
     * (see {@link #excludePreservedTablesFromRestore(Path)}); restored config tables are
     * then migrated to the running schema.
     *
     * <p>The set of currently-active topics is captured <em>before</em> anything
     * is stopped, and every topic in that set is resumed in a {@code finally}
     * block regardless of outcome — including when {@link RecordingCoordinator#stopAll()}
     * itself throws partway through pausing recorders, and including when an
     * individual {@link RecordingCoordinator#restartTopic(String)} call fails for
     * one topic (that failure is caught and logged so it can never mask the
     * original exception, and the remaining topics are still resumed). A failed
     * or successful restore therefore never leaves a topic stopped indefinitely.
     * Once the restore completes, the restored row counts are verified against
     * the counts recorded in {@code snapshots.row_counts} at snapshot-creation
     * time; a mismatch throws {@link com.joxette.api.error.SnapshotVerificationException}
     * rather than silently returning with corrupted or truncated data.
     */
    public void restoreSnapshot(String name) throws SQLException {
        validateSnapshotName(name);
        Path snapshotDir = snapshotsBase.resolve(name);
        if (!Files.exists(snapshotDir)) {
            throw com.joxette.api.error.ResourceNotFoundException.snapshot(name);
        }
        Map<String, Long> expectedRowCounts = loadStoredRowCounts(name);
        // Taken before pausing any recorder, so a refusal leaves everything running.
        List<String> heldTargets = acquireEveryCompactionTarget();
        try {
            restoreSnapshotExcludingCompaction(name, snapshotDir, expectedRowCounts);
        } finally {
            heldTargets.forEach(compactionLocks::releaseExclusive);
        }
    }

    /**
     * Takes compaction's lock for every cassette table in {@code lake.main}, or none:
     * a restore rewrites all of them, so it must not overlap a merge on any.
     *
     * <p>{@code IMPORT DATABASE} replaces {@code compaction_locks} with the snapshot's
     * copy, so the catalog rows taken here don't survive the restore — the in-process
     * claim {@link CompactionLockManager#tryAcquireExclusive} records is what keeps this
     * instance's compaction out for the duration.
     */
    private List<String> acquireEveryCompactionTarget() throws SQLException {
        List<String> targets = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT table_name FROM duckdb_tables()" +
                         " WHERE database_name = 'lake' AND schema_name = 'main' ORDER BY table_name")) {
                while (rs.next()) {
                    CompactionLockManager.targetForLakeTable(rs.getString("table_name")).ifPresent(targets::add);
                }
            }
        }
        List<String> held = new ArrayList<>();
        for (String target : targets) {
            if (!compactionLocks.tryAcquireExclusive(target)) {
                held.forEach(compactionLocks::releaseExclusive);
                throw com.joxette.api.error.ConflictException.compactionInProgress(target);
            }
            held.add(target);
        }
        return held;
    }

    private void restoreSnapshotExcludingCompaction(String name, Path snapshotDir,
                                                    Map<String, Long> expectedRowCounts) throws SQLException {
        log.warn("Restoring snapshot '{}' from {} — all existing tables will be replaced", name, snapshotDir);

        // Captured before any stop attempt so the finally block below always knows
        // the full set of topics to resume, even if stopAll() fails partway through.
        //
        // Known limitation (pre-existing, not fixed here): RecordingCoordinator.activeTopics()
        // returns an empty set while the coordinator actor is mid-restart. In that narrow
        // window this call silently captures zero topics, so stopAll() below pauses nothing
        // and the finally block resumes nothing — the restore proceeds against whatever
        // recorders are actually live at that moment instead of pausing them first.
        Set<String> pausedTopics = recordingCoordinator.activeTopics();
        // read before IMPORT DATABASE replaces the snapshots table
        Optional<Instant> snapshotCreatedAt = snapshotCreatedAt(name);
        log.info("Restore '{}': pausing {} active recorder(s): {}", name, pausedTopics.size(), pausedTopics);
        try {
            recordingCoordinator.stopAll();
            clearRestoreStaging();
            Path staged = stageSnapshotForImport(snapshotDir, restoreStagingDir());   // a partial copy is removed on failure
            stagingInUse.add(staged);
            try {
                patchSchemaSqlForRestore(staged);
                excludePreservedTablesFromRestore(staged);
                // One monitor hold from IMPORT to the migrations: nothing on the shared connection sees restored config
                // tables of an older shape in between.
                synchronized (duckDB) {
                    try (Statement st = duckDB.createStatement()) {
                        st.execute("IMPORT DATABASE '" + staged + "'");
                    }
                    // A snapshot older than the running schema restores its config tables in their old shape: migrate
                    // them now, in startup order, rather than at the next restart (a legacy tagging-rules table breaks
                    // tagging).
                    com.joxette.db.SchemaManager.createConfigTables(duckDB);
                    // Restore lake (DuckLake) cassette tables from the Parquet files exported
                    // alongside the main snapshot.
                    restoreLakeTables(snapshotDir);
                    verifyRestoredRowCounts(name, expectedRowCounts);
                }
            } finally {
                // after the monitor is released: file I/O never holds the shared connection
                try {
                    deleteRecursively(staged);
                } finally {
                    stagingInUse.remove(staged);
                }
            }
            log.info("Snapshot '{}' restored", name);
            warnAboutErasuresAfterSnapshot(name, snapshotCreatedAt);
        } finally {
            log.info("Restore '{}': resuming {} recorder(s)", name, pausedTopics.size());
            List<String> failedToResume = new ArrayList<>();
            for (String topic : pausedTopics) {
                try {
                    recordingCoordinator.restartTopic(topic);
                } catch (RuntimeException e) {
                    // Never let a single topic's resume failure propagate: that would
                    // both skip resuming the remaining topics and (classic try/finally
                    // footgun) replace whatever exception the try block was already
                    // throwing (e.g. a SnapshotVerificationException) with this one.
                    failedToResume.add(topic);
                    log.error("Restore '{}': failed to resume recorder for topic '{}' — " +
                            "it may remain stopped until manually restarted via POST /topics/{}/resume",
                            name, topic, topic, e);
                }
            }
            if (!failedToResume.isEmpty()) {
                log.error("Restore '{}': {} of {} recorder(s) failed to resume automatically: {}",
                        name, failedToResume.size(), pausedTopics.size(), failedToResume);
            }
        }
    }

    private Optional<Instant> snapshotCreatedAt(String name) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT created_at FROM snapshots WHERE name = ?")) {
                ps.setString(1, name);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() && rs.getObject(1) != null
                            ? Optional.of(rs.getObject(1, OffsetDateTime.class).toInstant()) : Optional.empty();
                }
            }
        }
    }

    /**
     * The ledger survives a restore but the lake rows don't: data erased after the snapshot is back. Warns with the
     * number of such erasures (never ids or digests) so they can be repeated.
     */
    private void warnAboutErasuresAfterSnapshot(String name, Optional<Instant> createdAt) {
        if (createdAt.isEmpty()) {
            log.debug("Restore '{}': no snapshot creation time recorded; erasures after it not counted", name);
            return;
        }
        long erasures;
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT count(*) FROM entity_erasures WHERE erased_at > ?")) {
                ps.setObject(1, createdAt.get().atOffset(java.time.ZoneOffset.UTC));
                try (ResultSet rs = ps.executeQuery()) {
                    erasures = rs.next() ? rs.getLong(1) : 0L;
                }
            } catch (SQLException e) {
                log.warn("Restore '{}': could not count the erasures recorded after the snapshot: {}", name, e.getMessage());
                return;
            }
        }
        if (erasures > 0) {
            log.warn("Restore '{}': at least {} erasure(s) recorded after snapshot '{}' ({}) — the restored data includes "
                    + "what they deleted; repeat those GDPR deletes (entity_erasures lists them by digest only). A lower "
                    + "bound: a delete committed while the snapshot was being exported is not counted.",
                    name, erasures, name, createdAt.get());
        }
    }

    private Map<String, Long> loadStoredRowCounts(String name) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT row_counts FROM snapshots WHERE name = ?")) {
                ps.setString(1, name);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return Map.of();
                    String json = rs.getString("row_counts");
                    if (json == null || json.isBlank()) return Map.of();
                    try {
                        return objectMapper.readValue(json, new TypeReference<Map<String, Long>>() {});
                    } catch (JacksonException e) {
                        log.warn("Restore '{}': could not parse stored row_counts ({}); skipping verification",
                                name, e.getMessage());
                        return Map.of();
                    }
                }
            }
        }
    }

    /** Must be called inside {@code synchronized(duckDB)}, after {@link #restoreLakeTables(Path)}. */
    private void verifyRestoredRowCounts(String name, Map<String, Long> expected) throws SQLException {
        if (expected.isEmpty()) {
            log.debug("Restore '{}': no stored row_counts metadata to verify against (older snapshot?)", name);
            return;
        }
        Map<String, Long> actual = new LinkedHashMap<>();
        for (Map.Entry<String, Long> entry : expected.entrySet()) {
            String table = entry.getKey();
            long count;
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM lake.main." + table)) {
                count = rs.next() ? rs.getLong(1) : -1L;
            } catch (SQLException e) {
                log.warn("Restore '{}': could not verify table {} ({})", name, table, e.getMessage());
                count = -1L;
            }
            actual.put(table, count);
        }
        boolean mismatch = expected.entrySet().stream()
                .anyMatch(e -> !e.getValue().equals(actual.get(e.getKey())));
        if (mismatch) {
            throw com.joxette.api.error.SnapshotVerificationException.rowCountMismatch(name, expected, actual);
        }
        log.info("Restore '{}': verified row counts for {} lake table(s)", name, expected.size());
    }

    /**
     * Rewrites the {@code schema.sql} of a staged snapshot copy ({@link #stageSnapshotForImport}) so that
     * {@code IMPORT DATABASE} is idempotent when the Spring context has already
     * created the same sequences, tables, and views.
     *
     * <p>DuckDB's {@code EXPORT DATABASE} generates bare {@code CREATE} statements.
     * When {@code IMPORT DATABASE} replays them against a live database the
     * {@code "already exists"} error aborts the entire restore.  Replacing every
     * {@code CREATE} with {@code CREATE OR REPLACE} makes each statement a no-op
     * when the object already has the correct structure, and drops-and-recreates
     * it otherwise — which is the correct restore semantics.
     */
    private static void patchSchemaSqlForRestore(Path snapshotDir) {
        Path schemaSql = snapshotDir.resolve("schema.sql");
        if (!Files.exists(schemaSql)) {
            return;
        }
        try {
            String original = Files.readString(schemaSql);
            // Sequences: use IF NOT EXISTS (a snapshot an older build patched in place already says so) to keep the existing sequence (dropping one
            // that a table depends on would require CASCADE and lose the counter).
            // Tables/views/types: use OR REPLACE so data is wiped and schema is refreshed.
            String patched = original
                    .replaceAll("CREATE SEQUENCE (?!IF NOT EXISTS )", "CREATE SEQUENCE IF NOT EXISTS ")
                    .replace("CREATE TABLE ", "CREATE OR REPLACE TABLE ")
                    .replace("CREATE VIEW ", "CREATE OR REPLACE VIEW ")
                    .replace("CREATE TYPE ", "CREATE OR REPLACE TYPE ")
                    .replace("CREATE MACRO ", "CREATE OR REPLACE MACRO ");
            if (!patched.equals(original)) {
                Files.writeString(schemaSql, patched);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to patch schema.sql for restore in " + snapshotDir, e);
        }
    }

    /** Sibling of {@code snapshots/}: each restore's patched copy of a snapshot's top-level files, deleted afterwards. */
    static final String RESTORE_STAGING_DIR = "restore-staging";

    /**
     * Copies the snapshot's top-level files ({@code schema.sql}, {@code load.sql}, the config tables' data files; not
     * {@code lake/}) into a fresh directory under {@code stagingParent}, so the restore patches and imports the copy and
     * never writes to the snapshot: the backup keeps the ledger, and a snapshot restores any number of times. DuckDB
     * resolves {@code load.sql}'s paths against the directory being imported.
     */
    static Path stageSnapshotForImport(Path snapshotDir, Path stagingParent) {
        Path staged = null;
        try {
            Files.createDirectories(stagingParent);
            staged = Files.createTempDirectory(stagingParent, snapshotDir.getFileName() + "-");
            try (Stream<Path> files = Files.list(snapshotDir)) {
                for (Path f : files.filter(Files::isRegularFile).toList()) {
                    Files.copy(f, staged.resolve(f.getFileName()));
                }
            }
            return staged;
        } catch (IOException e) {
            if (staged != null) deleteRecursively(staged);
            throw new UncheckedIOException("Failed to stage snapshot " + snapshotDir + " for restore", e);
        }
    }

    /**
     * Removes staging copies a crashed restore left in {@code restore-staging/} (they hold config rows: broker
     * credentials, the deletion ledger). Runs at startup and before each restore; a copy an in-flight restore of this
     * process is importing is kept.
     */
    @jakarta.annotation.PostConstruct
    public void clearRestoreStaging() {
        Path staging = restoreStagingDir();
        if (!Files.isDirectory(staging)) return;
        try (Stream<Path> entries = Files.list(staging)) {
            for (Path leftover : entries.toList()) {
                if (stagingInUse.contains(leftover)) continue;
                log.info("Removing restore staging copy left behind: {}", leftover.getFileName());
                deleteRecursively(leftover);
            }
        } catch (IOException e) {
            log.warn("Could not list the restore staging directory {}: {}", staging, e.getMessage());
        }
    }

    private Path restoreStagingDir() {
        return snapshotsBase.resolveSibling(RESTORE_STAGING_DIR);
    }

    /** Staging copies of restores running now (concurrent restores of tables-less lakes take no compaction lock). */
    private final Set<Path> stagingInUse = java.util.concurrent.ConcurrentHashMap.newKeySet();


    /** Best effort: a staging copy left behind is only disk space, never read again. */
    static void deleteRecursively(Path dir) {
        if (dir == null || !Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (IOException e) {
            log.warn("Could not delete the restore staging directory {}: {}", dir, e.getMessage());
        }
    }

    /** {@code CREATE [OR REPLACE] TABLE [IF NOT EXISTS] <name>(} / {@code CREATE [UNIQUE] INDEX … ON <name>(} / {@code COPY <name> FROM}. */
    private static final Pattern RESTORE_STATEMENT_TABLE = Pattern.compile(
            "^\\s*(?:CREATE\\s+(?:OR\\s+REPLACE\\s+)?TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?"
            + "|CREATE\\s+(?:UNIQUE\\s+)?INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?\\S+\\s+ON\\s+|COPY\\s+)"
            + "((?:\"?\\w+\"?\\.)*)\"?(\\w+)\"?\\s*(?:\\(|FROM\\b)",
            Pattern.CASE_INSENSITIVE);

    /**
     * Keeps the deletion ledger and the re-route jobs ({@link com.joxette.db.SchemaManager#RESTORE_PRESERVED_TABLES})
     * out of a restore: drops their {@code CREATE} / {@code COPY} statements from the staged copy's {@code schema.sql}
     * and {@code load.sql}, so {@code IMPORT DATABASE} neither replaces nor reloads them. Erasures, truncation
     * watermarks, rebuild marks, the ledger's {@code installed_at} and the job rows recorded after the snapshot therefore
     * survive it, and no job row comes back active without a runner.
     *
     * <p>Stripping rather than saving the live rows and re-inserting them afterwards: the live tables are never
     * dropped, so there is no window in which a failed or interrupted restore loses ledger rows, and nothing depends
     * on the snapshot's copy of the tables having today's columns. A snapshot without the tables is left unchanged.
     */
    static void excludePreservedTablesFromRestore(Path snapshotDir) {
        for (String file : List.of("schema.sql", "load.sql")) {
            Path sql = snapshotDir.resolve(file);
            if (!Files.exists(sql)) continue;
            try {
                String original = Files.readString(sql);
                StringBuilder kept = new StringBuilder(original.length());
                for (String line : original.split("(?<=\n)")) {
                    var m = RESTORE_STATEMENT_TABLE.matcher(line);
                    boolean ledgerTable = m.find()
                            && (m.group(1).isEmpty() || m.group(1).replace("\"", "").toLowerCase(java.util.Locale.ROOT).endsWith("main."))
                            && com.joxette.db.SchemaManager.RESTORE_PRESERVED_TABLES.contains(m.group(2).toLowerCase(java.util.Locale.ROOT));
                    if (!ledgerTable) kept.append(line);
                }
                if (kept.length() != original.length()) {
                    Files.writeString(sql, kept.toString());
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to exclude the preserved tables from the restore in " + snapshotDir, e);
            }
        }
    }

    /**
     * Exports every table in the {@code lake.main} schema to a Parquet file alongside
     * the main snapshot directory so that {@link #restoreLakeTables(Path)} can reload them.
     *
     * <p>Files are written to {@code <snapshotDir>/lake/<tableName>.parquet}.
     * Must be called inside {@code synchronized(duckDB)}.
     */
    private Map<String, Long> exportLakeTables(Path snapshotDir) throws SQLException {
        Path lakeDir = snapshotDir.resolve("lake");
        try {
            Files.createDirectories(lakeDir);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create lake snapshot dir: " + lakeDir, e);
        }
        List<String> tableNames = new ArrayList<>();
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT table_name FROM duckdb_tables()" +
                     " WHERE database_name = 'lake' AND schema_name = 'main'" +
                     " ORDER BY table_name")) {
            while (rs.next()) {
                tableNames.add(rs.getString("table_name"));
            }
        }
        Map<String, Long> rowCounts = new LinkedHashMap<>();
        for (String tableName : tableNames) {
            Path parquet = lakeDir.resolve(tableName + ".parquet");
            // COPY ... TO writes all rows as a single Parquet file.
            try (Statement st = duckDB.createStatement()) {
                st.execute("COPY lake.main." + tableName +
                           " TO '" + parquet + "' (FORMAT PARQUET)");
            }
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM lake.main." + tableName)) {
                rowCounts.put(tableName, rs.next() ? rs.getLong(1) : 0L);
            }
            log.debug("Snapshot: exported lake table {} → {}", tableName, parquet);
        }
        log.info("Snapshot: exported {} lake table(s) to {}", tableNames.size(), lakeDir);
        return rowCounts;
    }

    /**
     * Restores lake cassette tables from the Parquet files created by
     * {@link #exportLakeTables(Path)} during snapshot creation.
     *
     * <p>Each {@code lake/<table>.parquet} file found in the snapshot is loaded via
     * {@code DELETE FROM} + {@code INSERT INTO … BY NAME SELECT * FROM read_parquet(…)} (columns added since the
     * backup, e.g. {@code ix_stamp}, come back NULL; a general table that lacks {@code ix_stamp} gets it added first, so
     * a backup that has it restores) in a
     * single transaction per table, which replaces the table contents atomically
     * without dropping the table (preserving the DuckLake schema metadata).
     *
     * <p>Must be called inside {@code synchronized(duckDB)}.
     */
    private void restoreLakeTables(Path snapshotDir) throws SQLException {
        Path lakeDir = snapshotDir.resolve("lake");
        if (!Files.exists(lakeDir)) {
            log.debug("Restore: no lake/ sub-directory in snapshot '{}' — skipping lake restore",
                      snapshotDir.getFileName());
            return;
        }
        // Collect existing lake table names so we only restore tables that are present.
        Set<String> existingTables = new HashSet<>();
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT table_name FROM duckdb_tables()" +
                     " WHERE database_name = 'lake' AND schema_name = 'main'")) {
            while (rs.next()) {
                existingTables.add(rs.getString("table_name"));
            }
        }
        List<Path> parquetFiles;
        try (Stream<Path> s = Files.list(lakeDir)) {
            parquetFiles = s.filter(p -> p.getFileName().toString().endsWith(".parquet"))
                            .sorted()
                            .toList();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot list lake snapshot dir: " + lakeDir, e);
        }
        for (Path parquet : parquetFiles) {
            String fileName = parquet.getFileName().toString();
            String tableName = fileName.substring(0, fileName.length() - ".parquet".length());
            if (!existingTables.contains(tableName)) {
                log.warn("Restore: lake table {} not found in current schema — skipping", tableName);
                continue;
            }
            // One transaction per table: under autocommit the DELETE would commit on its
            // own, so an INSERT failing on a transient read left the table empty.
            session.inTransaction("restore: reload lake table " + tableName, conn -> {
                try (Statement st = conn.createStatement()) {
                    if (tableName.startsWith("general_")) {
                        // a backup with ix_stamp may meet a table without it (older lake snapshot, failed migration)
                        st.execute("ALTER TABLE lake.main." + tableName + " ADD COLUMN IF NOT EXISTS "
                                + com.joxette.db.SchemaManager.IX_STAMP_COLUMN + " VARCHAR");
                    }
                    st.execute("DELETE FROM lake.main." + tableName);
                    st.execute("INSERT INTO lake.main." + tableName +
                               " BY NAME SELECT * FROM read_parquet('" + parquet + "')");
                }
            });
            log.debug("Restore: reloaded lake table {} from {}", tableName, parquet);
        }
        log.info("Restore: reloaded {} lake table(s) from {}", parquetFiles.size(), lakeDir);
    }

    /**
     * Creates a local {@code EXPORT DATABASE} snapshot, uploads all its files to an
     * S3-compatible object store, records the snapshot in {@code lake.snapshots}, and
     * then removes the local directory (it's now safely in object storage).
     *
     * <p>Requires {@code joxette.object-store.bucket} to be configured; throws
     * {@link IllegalStateException} otherwise.
     *
     * @param name snapshot name — must match {@code [a-zA-Z0-9_-]+}
     * @return metadata including the S3 base URI
     */
    public ObjectStoreSnapshotInfo exportSnapshotToObjectStore(String name) throws SQLException {
        if (s3Client == null) {
            throw com.joxette.api.error.UpstreamUnavailableException.objectStoreNotConfigured();
        }
        // Create the local snapshot first (validates name, runs EXPORT DATABASE, inserts metadata row).
        SnapshotInfo snapshot = createSnapshot(name);
        Path snapshotDir = snapshotsBase.resolve(name);

        var os = properties.getObjectStore();
        String keyPrefix = (os.getPrefix() != null && !os.getPrefix().isBlank()
                ? os.getPrefix() + "/" : "") + name + "/";

        // Collect all files before streaming to avoid interleaving with directory walk.
        List<Path> files;
        try (Stream<Path> walk = Files.walk(snapshotDir)) {
            files = walk.filter(Files::isRegularFile).toList();
        } catch (IOException e) {
            throw com.joxette.api.error.UpstreamUnavailableException.objectStore(
                    "Cannot read snapshot directory: " + snapshotDir, e);
        }

        log.info("Uploading snapshot '{}' to s3://{}/{} ({} files)", name, os.getBucket(), keyPrefix, files.size());
        for (Path file : files) {
            String relPath = snapshotDir.relativize(file).toString().replace('\\', '/');
            String key = keyPrefix + relPath;
            uploadWithRetry(file, key, os.getBucket());
        }
        log.info("Snapshot '{}' uploaded: {} files to s3://{}/{}", name, files.size(), os.getBucket(), keyPrefix);

        // Local directory is no longer needed — the object store is the source of truth.
        try {
            deleteDirectory(snapshotDir);
        } catch (IOException e) {
            // Non-fatal: stale local directory, but the upload succeeded.
            log.warn("Failed to delete local snapshot directory '{}' after upload: {}", snapshotDir, e.getMessage());
        }

        String uri = "s3://" + os.getBucket() + "/" + keyPrefix;
        return new ObjectStoreSnapshotInfo(snapshot.name(), snapshot.createdAt(), snapshot.sizeBytes(), uri);
    }

    // -------------------------------------------------------------------------
    // S3 upload helpers
    // -------------------------------------------------------------------------

    private static final long S3_RETRY_INITIAL_MS  = 1_000;
    private static final double S3_RETRY_MULTIPLIER = 2.0;
    private static final long S3_RETRY_MAX_MS      = 30_000;
    private static final int  S3_RETRY_MAX_ATTEMPTS = 5;

    private void uploadWithRetry(Path file, String key, String bucket) {
        long delayMs = S3_RETRY_INITIAL_MS;
        int attempt  = 0;
        while (true) {
            try {
                log.debug("Uploading snapshot file: {}", key);
                s3Client.putObject(req -> req.bucket(bucket).key(key), RequestBody.fromFile(file));
                if (attempt > 0) {
                    log.info("S3 upload succeeded for '{}' after {} retries", key, attempt);
                }
                return;
            } catch (SdkException e) {
                if (!e.retryable() || ++attempt >= S3_RETRY_MAX_ATTEMPTS) {
                    throw com.joxette.api.error.UpstreamUnavailableException.objectStore(
                            "S3 upload failed for '" + key + "' after " + attempt + " attempt(s): " + e.getMessage(), e);
                }
                log.warn("S3 upload transient failure for '{}' (attempt {}/{}), retrying in {} ms: {}",
                        key, attempt, S3_RETRY_MAX_ATTEMPTS, delayMs, e.getMessage());
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw com.joxette.api.error.UpstreamUnavailableException.objectStore(
                            "Interrupted during S3 upload retry for " + key, ie);
                }
                delayMs = Math.min((long) (delayMs * S3_RETRY_MULTIPLIER), S3_RETRY_MAX_MS);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Rebuild known_entities from cassette data
    // -------------------------------------------------------------------------

    /**
     * Rebuilds the {@code known_entities} registry from scratch by scanning all
     * configured entity-cassette tables ({@code lake.main.entity_*}).
     *
     * <p>For each entity type, computes the earliest and most-recent
     * {@code recorded_at} timestamps per {@code (entity_type, entity_id)} pair and
     * upserts them into {@code known_entities}.  Existing rows for entity IDs that
     * still have cassette data are updated; orphan rows for entity IDs that no
     * longer exist in the cassette are removed.
     *
     * <p>Equivalent to {@code rebuildKnownEntities(false)} — see the overload for
     * the {@code recoverOrphanedFiles} contract.
     *
     * @return number of entity rows upserted
     * @throws SQLException if any DB operation fails
     */
    public long rebuildKnownEntities() throws SQLException {
        return rebuildKnownEntities(false);
    }

    /**
     * Rebuilds the {@code known_entities} registry from scratch by scanning all
     * configured entity-cassette tables ({@code lake.main.entity_*}).
     *
     * <p>For each entity type, computes the earliest and most-recent
     * {@code recorded_at} timestamps per {@code (entity_type, entity_id)} pair and
     * upserts them into {@code known_entities}.  Existing rows for entity IDs that
     * still have cassette data are updated; orphan rows for entity IDs that no
     * longer exist in the cassette are removed.
     *
     * <p>The normal (catalog-intact) path treats each table's live row count as
     * authoritative — including {@code 0} — because DuckLake's live view already
     * unions inlined and Parquet data and already excludes logically-deleted rows.
     * A zero count from a genuinely truncated or GDPR-erased entity type must stay
     * zero, never be "recovered" from the still-present-but-superseded Parquet files.
     *
     * <p><b>{@code recoverOrphanedFiles}</b> opts into a disaster-recovery fallback for
     * the one case where a zero count is <em>not</em> authoritative: the local
     * {@code .ducklake} catalog file was lost/reset, {@code SchemaManager} silently
     * recreated the (now catalog-amnesiac) entity tables at startup, and the original
     * Parquet files are still sitting on object storage, orphaned from any catalog.
     * See {@link #resolveEntityDataSource} for exactly how that fallback is scoped and
     * gated — it is deliberately opt-in because "zero known files" is structurally
     * indistinguishable from "this entity type has simply never had data yet", which
     * is the common case on every fresh install. Pass {@code true} only as a deliberate
     * operator action after confirming catalog loss, not as a routine default.
     *
     * @param recoverOrphanedFiles whether to fall back to a per-table-scoped raw Parquet
     *                             scan when a table has zero live rows AND zero files
     *                             tracked by the current catalog (see {@link #resolveEntityDataSource})
     * @return number of entity rows upserted
     * @throws SQLException if any DB operation fails
     */
    public long rebuildKnownEntities(boolean recoverOrphanedFiles) throws SQLException {
        return recordedRebuild(() -> rebuildKnownEntitiesUnrecorded(recoverOrphanedFiles));
    }

    /**
     * What {@link #rebuildKnownEntities(Set, Connection)} did.
     *
     * @param entities    {@code known_entities} rows written for the rebuilt types
     * @param approximate the rows may miss or double-count ingest that wrote while the rebuild ran (always true when a
     *                    type was rebuilt, see the method)
     */
    public record RebuildResult(long entities, boolean approximate) {}

    /** Scratch table of the per-type rebuild, in the config database's {@code main}; one rebuild at a time uses it. */
    static final String REBUILD_SCRATCH = "known_entities_rebuild_scratch";
    private static final Object PER_TYPE_REBUILD = new Object();
    /** Test seam: runs on the reroute connection right after the scan, before the swap (shared monitor not held). */
    private volatile Runnable afterRebuildScan = () -> {};

    void afterRebuildScan(Runnable hook) {
        this.afterRebuildScan = hook;
    }

    /**
     * Rebuilds the {@code known_entities} rows of {@code entityTypes} only, from their {@code lake.main.entity_<type>}
     * tables; every other type's rows are left as they are. A whole-topic re-route job ends with it for its routed
     * types (spec 11.9, rebuild delta 5.3/5.7), which settles the bounds, {@code source_topics} and
     * {@code last_message_type} its deltas never shrink. Recorded in {@code known_entities_rebuilds} like the full
     * rebuild; an empty set does nothing (no rebuild row).
     *
     * <p>Lake and object-storage work never holds the shared monitor. On {@code rerouteConn} (synchronized on itself;
     * {@code rerouteDuckDbConnection}, {@code http_timeout=30}): each type's inlined rows are flushed, then one
     * {@code GROUP BY entity_id} scan per type writes the per-(type, id) aggregates to the plain scratch table
     * {@value #REBUILD_SCRATCH} in the config database (a {@code duplicate()} shares it with the shared connection).
     * Memory: the aggregates are never held in Java; the scratch table holds one small row per id (id, bounds, count,
     * topics, message type) and DuckDB spills it to disk like any table. Only then does {@code synchronized(duckDB)}
     * swap them in, in one transaction: delete the types' rows and insert the scratch rows. A missing table is skipped
     * (its type ends with no rows). No orphaned-file recovery and no {@code CHECKPOINT}.
     *
     * <p>Deletes that commit between the scan and the swap: an erased id (in entity_erasures, any time) the registry
     * no longer has is left out of the swap; a type truncated since then (a watermark of its incarnation) or deleted or re-created
     * meanwhile is not swapped at all, its rows stay as they were. Retention deletes in that window are not detected:
     * the swap may restore registry rows for ids retention just removed, or bounds older than their rows (stale
     * entries only, no data comes back).
     *
     * <p>The result is <b>always approximate</b> when a type was rebuilt: ingest increments of those types whose lake
     * rows commit after the scan's snapshot and whose upserts land before the swap are lost by it, and upserts still
     * pending at the swap for rows the scan already counted are added twice. Telling these apart would need the
     * recorders' in-flight state; the job reports {@code knownEntitiesApproximate} instead.
     */
    public RebuildResult rebuildKnownEntities(Set<String> entityTypes, Connection rerouteConn) throws SQLException {
        if (entityTypes.isEmpty()) return new RebuildResult(0, false);
        List<String> types = List.copyOf(new java.util.TreeSet<>(entityTypes));
        types.forEach(com.joxette.db.SchemaManager::validateEntityType);
        synchronized (PER_TYPE_REBUILD) {
            long rows = recordedRebuild(() -> rebuildTypesUnrecorded(types, rerouteConn));
            return new RebuildResult(rows, true);
        }
    }

    @FunctionalInterface
    private interface Rebuild {
        long run() throws SQLException;
    }

    private long recordedRebuild(Rebuild rebuild) throws SQLException {
        // Spec 11.7: known_entities_rebuilds marks the run (start, then end even when it fails)
        Instant started = erasureLedger == null ? null : erasureLedger.recordRebuildStart();
        try {
            return rebuild.run();
        } finally {
            if (started != null) {
                try {
                    erasureLedger.recordRebuildEnd(started);
                } catch (SQLException | RuntimeException e) {
                    log.warn("Could not record the end of the known_entities rebuild started at {}: {}", started, e.getMessage());
                }
            }
        }
    }

    /**
     * Per-(type, id) aggregates over an entity table's rows: message_count counts rows (copies included, as ingest
     * and the re-route deltas do); last_message_type is the newest row's, as ingest's last write leaves it: ingest stamps
     * one recorded_at per batch, so ties are broken by (topic, kafka_partition, kafka_offset), which is ingest's order
     * within a partition (across partitions of one batch it is a deterministic guess). The type
     * is validated against {@code [a-z][a-z0-9_]*} and inlined (a bound ? in the SELECT list of
     * INSERT...SELECT...GROUP BY confuses DuckDB's planner, especially over read_parquet).
     */
    private static String knownEntityAggregates(String entityType, String source) {
        return """
                SELECT '%s' AS entity_type, entity_id, MIN(recorded_at) AS first_seen, MAX(recorded_at) AS last_seen,
                       COUNT(*) AS message_count, list(DISTINCT topic ORDER BY topic) AS source_topics,
                       arg_max_null(message_type, (recorded_at, topic, kafka_partition, kafka_offset))
                           AS last_message_type
                FROM %s
                WHERE entity_id IS NOT NULL AND recorded_at IS NOT NULL
                GROUP BY entity_id
                """.formatted(entityType, source);
    }

    private long rebuildTypesUnrecorded(List<String> types, Connection rerouteConn) throws SQLException {
        // Taken before the scan: erasures, truncations and type deletes from here on may be missing from its snapshot
        Instant scanStart = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        Map<String, OffsetDateTime> incarnations = new java.util.HashMap<>();
        // 1. Lake work on the reroute connection only
        synchronized (rerouteConn) {
            try (PreparedStatement ps = rerouteConn.prepareStatement(
                    "SELECT created_at FROM entity_type_configs WHERE entity_type = ?")) {
                for (String type : types) {
                    ps.setString(1, type);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) incarnations.put(type, rs.getObject(1, OffsetDateTime.class));
                    }
                }
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(rerouteConn, "rebuildKnownEntities: incarnations");
                throw e;
            }
            try (Statement st = rerouteConn.createStatement()) {
                st.execute("CREATE OR REPLACE TABLE " + REBUILD_SCRATCH + " (entity_type VARCHAR, entity_id VARCHAR, "
                        + "first_seen TIMESTAMPTZ, last_seen TIMESTAMPTZ, message_count BIGINT, source_topics VARCHAR[], "
                        + "last_message_type VARCHAR)");
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(rerouteConn, "rebuildKnownEntities: scratch table");
                throw e;
            }
        }
        try {
            // Flush outside synchronized(rerouteConn): taking a table lock may use the shared connection's monitor,
            // and the flusher synchronizes on the connection itself per table. A held lock skips the flush: the scan
            // reads inlined rows anyway.
            for (String type : types) {
                String table = "entity_" + type;
                boolean exists;
                synchronized (rerouteConn) {
                    exists = lakeTableExists(rerouteConn, table);
                }
                if (exists) inlinedFlusher.flush(rerouteConn, List.of(table));
            }
            synchronized (rerouteConn) {
                for (String type : types) {
                    String table = "entity_" + type;
                    if (!lakeTableExists(rerouteConn, table)) {
                        log.warn("rebuildKnownEntities: table lake.main.{} not found, skipping", table);
                        continue;
                    }
                    try (Statement st = rerouteConn.createStatement()) {
                        st.execute("INSERT INTO " + REBUILD_SCRATCH + " "
                                + knownEntityAggregates(type, "lake.main." + table));
                    } catch (SQLException e) {
                        DuckDbSession.rollbackQuietly(rerouteConn, "rebuildKnownEntities: scan");
                        throw e;
                    }
                }
                afterRebuildScan.run();
            }

            // 2. The swap, one transaction on the shared connection
            long rows;
            synchronized (duckDB) {
                try (Statement st = duckDB.createStatement()) {
                    st.execute("BEGIN TRANSACTION");
                    rows = 0;
                    for (String type : types) {
                        if (!swappable(type, incarnations.get(type), scanStart)) continue;
                        dropErased(type);
                        try (PreparedStatement ps = duckDB.prepareStatement("DELETE FROM known_entities WHERE entity_type = ?")) {
                            ps.setString(1, type);
                            ps.executeUpdate();
                        }
                        try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO known_entities (entity_type, "
                                + "entity_id, first_seen, last_seen, message_count, source_topics, last_message_type) "
                                + "SELECT * FROM " + REBUILD_SCRATCH + " WHERE entity_type = ?")) {
                            ps.setString(1, type);
                            rows += ps.executeUpdate();
                        }
                    }
                    st.execute("COMMIT");
                } catch (SQLException e) {
                    DuckDbSession.rollbackQuietly(duckDB, "rebuildKnownEntities: swap");
                    throw e;
                }
            }
            log.info("rebuildKnownEntities: {} rows written for entity type(s) {}", rows, types);
            return rows;
        } finally {
            synchronized (rerouteConn) {
                try (Statement st = rerouteConn.createStatement()) {
                    st.execute("DROP TABLE IF EXISTS " + REBUILD_SCRATCH);
                } catch (SQLException e) {
                    DuckDbSession.rollbackQuietly(rerouteConn, "rebuildKnownEntities: drop scratch");
                    log.warn("rebuildKnownEntities: dropping {} failed: {}", REBUILD_SCRATCH, e.getMessage());
                }
            }
        }
    }

    /**
     * Whether the swap may replace {@code type}'s rows: the type still has the incarnation it had before the scan (not
     * deleted, re-created or newly created; a type without a config row before and after is fine) and no truncation watermark of that incarnation was written since the scan
     * started. Otherwise the scan may hold rows that are gone, and the type's registry rows are left as they are.
     * Must be called inside {@code synchronized(duckDB)}.
     */
    private boolean swappable(String type, OffsetDateTime incarnation, Instant scanStart) throws SQLException {
        OffsetDateTime now;
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT created_at FROM entity_type_configs WHERE entity_type = ?")) {
            ps.setString(1, type);
            try (ResultSet rs = ps.executeQuery()) {
                now = rs.next() ? rs.getObject(1, OffsetDateTime.class) : null;
            }
        }
        boolean same = incarnation == null ? now == null
                : now != null && now.toInstant().equals(incarnation.toInstant());
        if (!same) {
            log.warn("rebuildKnownEntities: the config of entity type '{}' was created, deleted or re-created during "
                    + "the rebuild; its rows are left as they are", type);
            return false;
        }
        Optional<Instant> truncated = com.joxette.erasure.ErasureLedger.latestTruncation(duckDB, type);
        if (truncated.isPresent() && !truncated.get().isBefore(scanStart)) {
            log.warn("rebuildKnownEntities: entity type '{}' was truncated during the rebuild; its rows are left as "
                    + "they are", type);
            return false;
        }
        return true;
    }

    /**
     * Removes from the scratch table the ids of {@code type} in the erasure ledger, so the swap can't bring an erased
     * id back. Candidates are the scratch ids the registry no longer has: an erasure deletes the registry row last, so
     * an erased id still in the registry is removed by that delete after the swap. They are checked against the
     * ledger under every known key with no time bound: an erasure records its ledger row before its locks and lake
     * delete, so one whose row predates the scan can still delete the rows the scan saw. Must be called inside
     * {@code synchronized(duckDB)}.
     */
    private void dropErased(String type) throws SQLException {
        if (erasureLedger == null) return;
        Set<String> candidates = new HashSet<>();
        try (PreparedStatement ps = duckDB.prepareStatement("SELECT s.entity_id FROM " + REBUILD_SCRATCH + " s "
                + "WHERE s.entity_type = ? AND NOT EXISTS (SELECT 1 FROM known_entities k "
                + "WHERE k.entity_type = s.entity_type AND k.entity_id = s.entity_id)")) {
            ps.setString(1, type);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) candidates.add(rs.getString(1));
            }
        }
        if (candidates.isEmpty()) return;
        Set<String> erased = erasureLedger.erasedAmong(duckDB, type, candidates);
        if (erased.isEmpty()) return;
        try (PreparedStatement ps = duckDB.prepareStatement(
                "DELETE FROM " + REBUILD_SCRATCH + " WHERE entity_type = ? AND entity_id = ?")) {
            for (String id : erased) {
                ps.setString(1, type);
                ps.setString(2, id);
                ps.executeUpdate();
            }
        }
        log.info("rebuildKnownEntities: {} erased id(s) of entity type '{}' were left out",
                erased.size(), type);
    }

    private long rebuildKnownEntitiesUnrecorded(boolean recoverOrphanedFiles) throws SQLException {
        List<String> entityTypes = configRepo.listEntityTypes().stream()
                .map(etc -> etc.entityType())
                .toList();

        long total = 0;
        // Flush the inline buffers so the entity-cassette tables are mostly Parquet before the scan; each table
        // under its lock (a held one stays inlined, which the scan reads anyway). Failures are non-fatal.
        try {
            inlinedFlusher.flush(duckDB, InlinedFlusher.lakeMainTables(duckDB));
        } catch (SQLException e) {
            DuckDbSession.rollbackQuietly(duckDB, "rebuildKnownEntities: listing lake tables");
            log.warn("rebuildKnownEntities: listing the lake tables to flush failed ({}); proceeding", e.getMessage());
        }
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                st.execute("CHECKPOINT");
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "rebuildKnownEntities: CHECKPOINT");
                throw e;
            }

            // Wipe the registry first so stale (deleted) entries are removed
            try (Statement st = duckDB.createStatement()) {
                st.execute("DELETE FROM known_entities");
            }

            for (String entityType : entityTypes) {
                com.joxette.db.SchemaManager.validateEntityType(entityType);
                String tableName = "entity_" + entityType;
                String src = "lake.main." + tableName;

                // Check the table exists before querying it
                boolean exists;
                try (PreparedStatement ps = duckDB.prepareStatement(
                        "SELECT 1 FROM duckdb_tables() WHERE database_name='lake' AND schema_name='main' AND table_name=?")) {
                    ps.setString(1, tableName);
                    try (ResultSet rs = ps.executeQuery()) {
                        exists = rs.next();
                    }
                }
                if (!exists) {
                    log.warn("rebuildKnownEntities: table {} not found, skipping", src);
                    continue;
                }

                // Determine the data source for this entity type.
                // Primary: the DuckLake-backed catalog table (fast, structured, deletion-aware).
                // Fallback: a per-table-scoped read_parquet() glob, opt-in only — see
                // resolveEntityDataSource() javadoc for the full contract.
                String dataSource = resolveEntityDataSource(src, tableName, entityType, recoverOrphanedFiles);
                if (dataSource == null) {
                    // No data found — either genuinely empty/deleted, or (with recovery
                    // disabled/inapplicable) orphaned-file recovery was not performed.
                    continue;
                }

                // entity_type is validated against [a-z][a-z0-9_]* — safe to inline.
                // A bound ? in the SELECT list of INSERT...SELECT...GROUP BY confuses DuckDB's
                // query planner (especially when the source is read_parquet), causing it to
                // collapse all rows into a single group instead of grouping by entity_id.
                String sql = "INSERT INTO known_entities (entity_type, entity_id, first_seen, last_seen, "
                        + "message_count, source_topics, last_message_type) "
                        + knownEntityAggregates(entityType, dataSource) + """
                        ON CONFLICT (entity_type, entity_id)
                        DO UPDATE SET
                            first_seen        = LEAST(known_entities.first_seen, excluded.first_seen),
                            last_seen         = GREATEST(known_entities.last_seen, excluded.last_seen),
                            message_count     = excluded.message_count,
                            source_topics     = excluded.source_topics,
                            last_message_type = excluded.last_message_type
                        """;

                try (Statement st = duckDB.createStatement()) {
                    st.execute(sql);
                }

                // Count how many rows were actually written for this entity type.
                // known_entities was wiped above, so every row here came from this INSERT.
                long rows;
                try (PreparedStatement countPs = duckDB.prepareStatement(
                        "SELECT COUNT(*) FROM known_entities WHERE entity_type = ?")) {
                    countPs.setString(1, entityType);
                    try (ResultSet rs = countPs.executeQuery()) {
                        rows = rs.next() ? rs.getLong(1) : 0L;
                    }
                }
                log.info("rebuildKnownEntities: upserted {} rows for entity type '{}'", rows, entityType);
                total += rows;
            }
        }
        log.info("rebuildKnownEntities complete: {} total rows upserted across {} entity type(s)",
                total, entityTypes.size());
        return total;
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Returns the SQL table expression to use as the data source when rebuilding
     * {@code known_entities} for one entity type.
     *
     * <ol>
     *   <li><b>Primary path:</b> {@code lake.main.entity_{type}} — the DuckLake-backed
     *       catalog table.  Used whenever it contains at least one live row.</li>
     *   <li><b>Zero rows, but the catalog still remembers this table's files:</b>
     *       {@link #tableHasTrackedFiles} finds a data file in the catalog's history for this
     *       table, even one a later snapshot retired. Deleting every row (GDPR erase,
     *       truncate, retention) retires the file but keeps it in history until snapshot
     *       expiry, so this proves the zero count is a real deletion, not catalog loss.
     *       DuckLake's live view already excludes deleted rows; trust it and return
     *       {@code null} rather than ever reading the raw Parquet bytes underneath.</li>
     *   <li><b>Zero rows AND zero tracked files, with {@code recoverOrphanedFiles=true}:</b>
     *       the current catalog has never heard of this table having any data — the
     *       one state consistent with (but not proof of) the {@code .ducklake} catalog
     *       file having been lost/reset while {@code SchemaManager} silently recreated
     *       the table empty at startup, with the original Parquet files orphaned on
     *       object storage.  Falls back to {@code read_parquet(objectStoragePath/main/
     *       {tableName}/**\/*.parquet)} — scoped to this table's own default DuckLake
     *       path convention (<a href="https://ducklake.select/docs/stable/duckdb/usage/paths">
     *       {@code {data_path}/{schema}/{table_name}/...}</a>), never a bucket-wide glob,
     *       so recovery for one entity type can never pick up another entity type's
     *       files.</li>
     * </ol>
     *
     * <p><b>Residual risk:</b> "zero tracked files" is still structurally indistinguishable
     * from "this entity type has simply never had data" — there is no catalog-independent
     * signal that can tell them apart, because by definition a lost/reset catalog knows
     * nothing about what it lost. That ambiguity is why the fallback is opt-in
     * ({@code recoverOrphanedFiles}) rather than automatic: an operator invoking recovery
     * after a confirmed catalog-loss incident is an acceptable use of the ambiguous signal;
     * a routine/scheduled rebuild silently guessing is not. See {@code docs/known-issues.md}
     * history and {@code RebuildKnownEntitiesIT} for the production incident this replaced
     * (an unconditional bucket-wide glob that both cross-contaminated entity types and
     * resurrected GDPR-deleted rows). A second, narrower residual risk is the window between
     * snapshot expiry and file cleanup: once the snapshots that retired a file expire, its
     * history row is gone, but the file stays on object storage until cleanup deletes it, so
     * under {@code recoverOrphanedFiles=true} it is a candidate for resurrection.
     *
     * <p>Returns {@code null} when no data is found or recovery was not requested/applicable.
     *
     * <p><b>Must be called inside {@code synchronized(duckDB)}.</b>
     *
     * @param catalogSrc  fully-qualified DuckLake table name, e.g. {@code lake.main.entity_fixture}
     * @param tableName   unqualified table name, e.g. {@code entity_fixture}
     * @param entityType  validated entity type name
     * @param recoverOrphanedFiles whether to attempt the opt-in orphaned-Parquet fallback
     * @return SQL expression to FROM-from, or {@code null} if no data found
     */
    private String resolveEntityDataSource(String catalogSrc, String tableName, String entityType,
                                            boolean recoverOrphanedFiles) throws SQLException {
        // --- Primary: check catalog table row count (already deletion-aware) ---
        long srcCount;
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + catalogSrc)) {
            srcCount = rs.next() ? rs.getLong(1) : 0L;
        }
        if (srcCount > 0) {
            log.info("rebuildKnownEntities: scanning {} rows from {} (catalog)", srcCount, catalogSrc);
            return catalogSrc;
        }

        // Zero live rows. Before ever considering a raw-storage scan, ask the catalog
        // whether it still tracks file history for this table — see javadoc above.
        if (tableHasTrackedFiles(tableName)) {
            log.info("rebuildKnownEntities: catalog table {} has 0 live rows but the catalog still " +
                     "tracks on-disk file history for '{}' (rows were deleted, e.g. GDPR erase or " +
                     "truncate) — trusting the deletion, not scanning raw storage", catalogSrc, tableName);
            return null;
        }

        if (!recoverOrphanedFiles) {
            log.warn("rebuildKnownEntities: catalog table {} is empty with no tracked file history for " +
                      "'{}' — this is consistent with either a genuinely-empty entity type or a lost/reset " +
                      "catalog with orphaned Parquet files still sitting on object storage, and " +
                      "orphaned-file recovery was NOT requested, so nothing was recovered for this type. " +
                      "If you believe this table's data was actually lost (not just never populated), " +
                      "re-run POST /cassettes/entities/rebuild-known-entities?recoverOrphanedFiles=true " +
                      "after confirming catalog loss.", catalogSrc, tableName);
            return null;
        }

        // --- Opt-in disaster-recovery fallback: try reading Parquet files directly from
        //     object storage, scoped to this table's own path. ---
        if (objectStoragePath == null || objectStoragePath.isBlank()) {
            log.warn("rebuildKnownEntities: catalog table {} is empty and no object-storage-path " +
                     "is configured — cannot fall back to direct Parquet scan for type '{}'",
                     catalogSrc, entityType);
            return null;
        }

        // Scoped to this table's own default DuckLake on-disk path — {data_path}/main/{tableName}/...
        // (see https://ducklake.select/docs/stable/duckdb/usage/paths) — never a bucket-wide glob,
        // so this can never pick up another entity type's (or the general cassettes') files.
        String base = objectStoragePath.endsWith("/")
                ? objectStoragePath : objectStoragePath + "/";
        String glob = base + "main/" + tableName + "/**/*.parquet";
        String parquetSrc = "read_parquet('" + glob + "', union_by_name=true, hive_partitioning=false)";

        log.warn("rebuildKnownEntities: catalog table {} is empty and untracked — " +
                 "recoverOrphanedFiles=true, falling back to table-scoped Parquet scan at '{}' for type '{}'",
                 catalogSrc, glob, entityType);

        long parquetCount;
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT COUNT(*) FROM " + parquetSrc +
                     " WHERE try_cast(entity_id AS VARCHAR) IS NOT NULL")) {
            parquetCount = rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            log.warn("rebuildKnownEntities: Parquet glob scan failed for type '{}' ({}); " +
                     "skipping — check object-storage credentials and path", entityType, e.getMessage());
            return null;
        }

        if (parquetCount == 0) {
            log.warn("rebuildKnownEntities: no entity rows found via Parquet glob '{}' for type '{}'; " +
                     "skipping", glob, entityType);
            return null;
        }

        log.info("rebuildKnownEntities: found {} entity rows via Parquet glob for type '{}'",
                 parquetCount, entityType);

        // Re-populate the empty catalog table from the orphaned Parquet files.
        // The catalog was reset, so lake.main.entity_{type} exists but is empty.
        // Copying the data back makes all downstream queries (replay, stats, compaction)
        // work normally without needing any further changes.
        //
        // Select only the 13 fixed entity-cassette columns by name to avoid column-count
        // mismatches when the Parquet files were written with a different (e.g. newer) schema.
        // union_by_name=true in the read_parquet() call ensures extra Parquet columns are
        // silently ignored and any missing columns are NULL-filled.
        log.info("rebuildKnownEntities: re-populating {} from orphaned Parquet files " +
                 "(catalog was reset; {} rows will be re-inserted)", catalogSrc, parquetCount);
        boolean repopulated = false;
        try (Statement st = duckDB.createStatement()) {
            st.execute(
                "INSERT INTO " + catalogSrc +
                " (recorded_at, entity_id, bucket, message_type, topic," +
                "  kafka_offset, kafka_partition, kafka_timestamp," +
                "  kafka_key, kafka_value, metadata, headers)" +
                " SELECT recorded_at, entity_id, bucket, message_type, topic," +
                "        kafka_offset, kafka_partition, kafka_timestamp," +
                "        kafka_key, kafka_value, metadata, headers" +
                " FROM " + parquetSrc +
                " WHERE entity_id IS NOT NULL AND recorded_at IS NOT NULL"
            );
            log.info("rebuildKnownEntities: catalog table {} re-populated from Parquet glob", catalogSrc);
            repopulated = true;
        } catch (SQLException e) {
            // Log but don't abort — known_entities rebuild will still proceed using
            // the parquetSrc directly.
            log.warn("rebuildKnownEntities: failed to re-populate {} from Parquet glob ({}); " +
                     "known_entities rebuild will use Parquet source but replay queries may still be empty",
                     catalogSrc, e.getMessage());
            // Emit a detailed schema diff so it is easy to diagnose which columns are
            // present in the Parquet files but missing in the current catalog table schema
            // (or vice-versa) — useful when old cassettes were written with a different
            // schema version.
            logParquetSchemaDiff(catalogSrc, parquetSrc);
        }

        // If re-population succeeded, use the catalog table as the data source so that
        // the GROUP BY in the subsequent known_entities INSERT works correctly through the
        // DuckLake-backed table (avoids DuckDB planner issues with read_parquet() in GROUP BY).
        return repopulated ? catalogSrc : parquetSrc;
    }

    /**
     * Returns whether the catalog has ever recorded a data file for any table named
     * {@code tableName} — at any snapshot, including files a later snapshot retired.
     *
     * <p>Reads {@code ducklake_data_file} history rather than {@code ducklake_list_files}:
     * since DuckLake 1.1 (DuckDB 2.0) a file whose rows are all deleted is retired from the
     * current snapshot immediately, so the current listing can no longer tell a deleted table
     * from one the catalog never knew. Retired files stay in history until snapshot expiry,
     * which is also when cleanup removes them from object storage.
     *
     * <p>Matches on name, not on the current {@code table_id}: a dropped and recreated table
     * (e.g. {@code DELETE /entities/{type}} then registering the type again) gets a new id but
     * writes to the same {@code main/{tableName}/} directory. Its predecessor's files are
     * deliberately deleted data, not orphans, so they must count here or the recovery scan
     * would read them back in.
     *
     * <p>Used by {@link #resolveEntityDataSource} to tell apart two very different reasons
     * a table can have zero live rows: rows that were deleted versus a table the current
     * catalog has never associated any file with at all.
     *
     * <p>If the metadata tables can't be read this fails <em>closed</em> — returns
     * {@code true} so the caller skips the fallback rather than risking a resurrection scan
     * when the signal can't be trusted.
     *
     * <p><b>Must be called inside {@code synchronized(duckDB)}.</b>
     *
     * @param tableName unqualified table name, e.g. {@code entity_fixture} — caller must have
     *                  already validated the entity type this is derived from
     */
    private boolean tableHasTrackedFiles(String tableName) {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT EXISTS (" +
                "  SELECT 1 FROM __ducklake_metadata_lake.ducklake_data_file df " +
                "  JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = df.table_id " +
                "  WHERE t.table_name = ?" +
                ")")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        } catch (SQLException e) {
            log.warn("rebuildKnownEntities: reading DuckLake file history for '{}' failed ({}); " +
                     "treating as having tracked file history to avoid an unsafe fallback scan",
                     tableName, e.getMessage());
            return true;
        }
    }

    /**
     * Logs a schema diff between the current catalog table and the Parquet files
     * when a re-population INSERT fails due to a column-count or type mismatch.
     *
     * <p>Emits three log lines:
     * <ol>
     *   <li>Catalog table columns (from {@code duckdb_columns()}).</li>
     *   <li>Parquet file columns (from a zero-row {@code DESCRIBE} of the glob).</li>
     *   <li>Columns present in Parquet but absent from the catalog table.</li>
     * </ol>
     *
     * <p>Failures inside this method are swallowed — it is called from an error
     * handler and must not raise a secondary exception.
     *
     * <p><b>Must be called inside {@code synchronized(duckDB)}.</b>
     */
    private void logParquetSchemaDiff(String catalogSrc, String parquetSrc) {
        try {
            // Catalog table columns: database_name='lake', schema_name='main', table_name='entity_...'
            // catalogSrc is e.g. lake.main.entity_fixture → split on '.'
            String[] parts = catalogSrc.split("\\.");
            String catalogDb    = parts.length > 0 ? parts[0] : "";
            String catalogSchema = parts.length > 1 ? parts[1] : "main";
            String catalogTable  = parts.length > 2 ? parts[2] : catalogSrc;

            List<String> catalogCols = new ArrayList<>();
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT column_name, data_type FROM duckdb_columns()" +
                    " WHERE database_name = ? AND schema_name = ? AND table_name = ?" +
                    " ORDER BY column_index")) {
                ps.setString(1, catalogDb);
                ps.setString(2, catalogSchema);
                ps.setString(3, catalogTable);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        catalogCols.add(rs.getString("column_name") + "(" + rs.getString("data_type") + ")");
                    }
                }
            }
            log.warn("rebuildKnownEntities schema-diff: catalog table {} columns [{}]: {}",
                     catalogSrc, catalogCols.size(), String.join(", ", catalogCols));

            // Parquet file columns: use DESCRIBE on a zero-row SELECT to get schema without scanning all data
            List<String> parquetCols = new ArrayList<>();
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "DESCRIBE SELECT * FROM " + parquetSrc + " LIMIT 0")) {
                while (rs.next()) {
                    parquetCols.add(rs.getString("column_name") + "(" + rs.getString("column_type") + ")");
                }
            }
            log.warn("rebuildKnownEntities schema-diff: Parquet glob columns [{}]: {}",
                     parquetCols.size(), String.join(", ", parquetCols));

            // Columns in Parquet but not in catalog (extra columns that caused the mismatch)
            List<String> parquetColNames = parquetCols.stream()
                    .map(c -> c.replaceAll("\\(.*\\)$", "")).toList();
            List<String> catalogColNames = catalogCols.stream()
                    .map(c -> c.replaceAll("\\(.*\\)$", "")).toList();
            List<String> extraInParquet = parquetColNames.stream()
                    .filter(c -> !catalogColNames.contains(c)).toList();
            List<String> missingFromParquet = catalogColNames.stream()
                    .filter(c -> !parquetColNames.contains(c)).toList();
            if (!extraInParquet.isEmpty()) {
                log.warn("rebuildKnownEntities schema-diff: columns in Parquet but NOT in catalog (extra): {}",
                         extraInParquet);
            }
            if (!missingFromParquet.isEmpty()) {
                log.warn("rebuildKnownEntities schema-diff: columns in catalog but NOT in Parquet (missing): {}",
                         missingFromParquet);
            }
            if (extraInParquet.isEmpty() && missingFromParquet.isEmpty()) {
                log.warn("rebuildKnownEntities schema-diff: column names match — mismatch may be positional " +
                         "(column count or type difference)");
            }
        } catch (Exception diagEx) {
            log.debug("rebuildKnownEntities: schema-diff diagnostic failed ({})", diagEx.getMessage());
        }
    }

    private static void validateSnapshotName(String name) {
        if (name == null || !SNAPSHOT_NAME.matcher(name).matches()) {
            throw com.joxette.api.error.ValidationException.field("name",
                    "must match [a-zA-Z0-9_-]+ (got '%s')".formatted(name));
        }
    }

    private static void deleteDirectory(Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.delete(p);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }

    private static long directorySize(Path dir) {
        try (Stream<Path> walk = Files.walk(dir)) {
            return walk.filter(Files::isRegularFile)
                    .mapToLong(f -> {
                        try { return Files.size(f); }
                        catch (IOException e) { return 0L; }
                    })
                    .sum();
        } catch (IOException e) {
            return -1;
        }
    }
}
