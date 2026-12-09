package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import com.joxette.db.SchemaManager;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Spec 8.3: the index on general rows must not name entity ids whose entity rows were removed, or entity filters and
 * {@code find=entity:} on topic sources (arm I) would keep matching them while today's probes (arm F) no longer do.
 * Besides the GDPR delete and entity retention (task C3b), two paths remove a type's entity rows wholesale:
 * <ul>
 *   <li><b>entity truncate</b> ({@link #truncateEntityCassette}): the general rows naming the type get
 *       {@code metadata = NULL} in the transaction that deletes the entity rows. Per topic of the entity rows, they are
 *       bounded by those rows' {@code kafka_timestamp} range and by their latest {@code recorded_at} (a message's general
 *       row is written before its entity rows, so a message recorded after the delete's snapshot keeps its index);</li>
 *   <li><b>entity-type delete</b> ({@link #scrubThenDrop}): every general row naming the type, in the topics of its
 *       entity rows and the topics it was mapped from, with no time bound, before the table is dropped (so a type
 *       recreated under the same name doesn't inherit stale ids).</li>
 * </ul>
 * Only rows with metadata naming the type are touched (a repeat finds nothing), and only general tables whose
 * {@code metadata} is VARIANT (others are never read through the index). Compaction's locks are taken for the entity
 * type and every general table rewritten (409 when a merge holds one). The work runs on its own {@code duplicate()} of the
 * shared connection, never holding the shared monitor across the rewrite; a commit conflict with a concurrent append is
 * retried ({@link #ATTEMPTS}), then 409 with nothing changed. It doesn't use the write channel's drain: these rewrites
 * can be large and would stall the recorders.
 */
@Service
public class EntityIndexScrubService {

    private static final Logger log = LoggerFactory.getLogger(EntityIndexScrubService.class);

    static final int ATTEMPTS = 5;
    private static final long RETRY_BASE_DELAY_MS = 100;

    /** A SQL action run while the locks are held. */
    @FunctionalInterface
    public interface SqlAction {
        void run() throws SQLException;
    }

    private final Connection duckDB;
    private final CompactionLockManager compactionLocks;

    public EntityIndexScrubService(Connection duckDB, CompactionLockManager compactionLocks) {
        this.duckDB = duckDB;
        this.compactionLocks = compactionLocks;
    }

    /** One general table to scrub and, for a truncate, its bounds. */
    record Target(String topic, String table, OffsetDateTime fromTs, OffsetDateTime toTs, OffsetDateTime recordedTo) {}

    /**
     * {@code DELETE FROM entity_<type>} with the general rows naming the type scrubbed in the same transaction.
     *
     * @return entity rows deleted
     */
    public long truncateEntityCassette(String type) throws SQLException {
        SchemaManager.validateEntityType(type);
        long[] counts = run(type, List.of(), true, null);
        log.info("Truncated entity cassette for type '{}': {} rows deleted, index metadata cleared on {} general row(s)",
                type, counts[1], counts[0]);
        return counts[1];
    }

    /**
     * Scrubs every general row naming {@code type} (topics of its entity rows and {@code mappedTopics}), then runs
     * {@code drop} (the table's DROP) while the locks are still held.
     */
    public void scrubThenDrop(String type, Collection<String> mappedTopics, SqlAction drop) throws SQLException {
        SchemaManager.validateEntityType(type);
        long[] counts = run(type, mappedTopics, false, drop);
        log.info("Entity type '{}' deleted: index metadata cleared on {} general row(s) naming it", type, counts[0]);
    }

    private long[] run(String type, Collection<String> mappedTopics, boolean truncate, SqlAction after)
            throws SQLException {
        String entityTarget = CompactionLockManager.targetForEntityType(type);
        if (!compactionLocks.tryAcquireExclusive(entityTarget)) throw ConflictException.compactionInProgress(entityTarget);
        List<String> held = new ArrayList<>(List.of(entityTarget));
        try (Connection lake = duckDB.unwrap(DuckDBConnection.class).duplicate()) {
            List<Target> targets;
            synchronized (lake) {
                targets = plan(lake, type, mappedTopics, truncate);
            }
            for (Target t : targets) {
                String target = CompactionLockManager.targetForLakeTable(t.table()).orElseThrow();
                if (held.contains(target)) continue;
                if (!compactionLocks.tryAcquireExclusive(target)) throw ConflictException.compactionInProgress(target);
                held.add(target);
            }
            long[] counts = inTransaction(lake, type, tx -> {
                long[] c = new long[2];
                for (Target t : targets) c[0] += scrub(tx, type, t);
                if (truncate) {
                    try (Statement st = tx.createStatement()) {
                        c[1] = st.executeUpdate("DELETE FROM lake.main.entity_" + type);
                    }
                }
                return c;
            });
            if (after != null) after.run();
            return counts;
        } finally {
            held.forEach(compactionLocks::releaseExclusive);
        }
    }

    /** The general tables to scrub: VARIANT-metadata tables of the entity rows' topics (and {@code mappedTopics}). */
    static List<Target> plan(Connection conn, String type, Collection<String> mappedTopics, boolean truncate)
            throws SQLException {
        Map<String, Target> byTopic = new LinkedHashMap<>();
        if (lakeTableExists(conn, "entity_" + type)) {
            try (PreparedStatement ps = conn.prepareStatement("SELECT topic, min(kafka_timestamp), max(kafka_timestamp),"
                    + " max(recorded_at) FROM lake.main.entity_" + type + " GROUP BY topic ORDER BY topic");
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String topic = rs.getString(1);
                    byTopic.put(topic, new Target(topic, generalTable(topic), rs.getObject(2, OffsetDateTime.class),
                            rs.getObject(3, OffsetDateTime.class), rs.getObject(4, OffsetDateTime.class)));
                }
            }
        }
        if (!truncate) {
            for (String topic : new LinkedHashSet<>(mappedTopics)) {
                byTopic.putIfAbsent(topic, new Target(topic, generalTable(topic), null, null, null));
            }
            // a drop has no time bound
            byTopic.replaceAll((k, t) -> new Target(t.topic(), t.table(), null, null, null));
        }
        // topics normalizing to one table share it: widen the bounds; tables without VARIANT metadata aren't indexed
        Map<String, Target> byTable = new LinkedHashMap<>();
        for (Target t : byTopic.values()) byTable.merge(t.table(), t, EntityIndexScrubService::widen);
        List<Target> targets = new ArrayList<>();
        for (Target t : byTable.values()) {
            if (variantMetadata(conn, t.table())) targets.add(t);
        }
        return targets;
    }

    private static Target widen(Target a, Target b) {
        if (a.fromTs() == null || b.fromTs() == null) return new Target(a.topic(), a.table(), null, null, null);
        return new Target(a.topic(), a.table(), min(a.fromTs(), b.fromTs()), max(a.toTs(), b.toTs()),
                max(a.recordedTo(), b.recordedTo()));
    }

    private static OffsetDateTime min(OffsetDateTime a, OffsetDateTime b) {
        return a.isBefore(b) ? a : b;
    }

    private static OffsetDateTime max(OffsetDateTime a, OffsetDateTime b) {
        return a.isAfter(b) ? a : b;
    }

    /** {@code metadata = NULL} on the rows of {@code t.table} naming {@code type}, within the target's bounds. */
    static long scrub(Connection conn, String type, Target t) throws SQLException {
        String member = "metadata.entities." + type;
        StringBuilder sql = new StringBuilder("UPDATE lake.main." + t.table() + " SET metadata = NULL"
                + " WHERE metadata IS NOT NULL AND " + member + " IS NOT NULL");
        if (t.fromTs() != null) sql.append(" AND kafka_timestamp BETWEEN ? AND ? AND recorded_at <= ?");
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            if (t.fromTs() != null) {
                ps.setObject(1, t.fromTs());
                ps.setObject(2, t.toTs());
                ps.setObject(3, t.recordedTo());
            }
            return ps.executeUpdate();
        }
    }

    @FunctionalInterface
    private interface TxWork {
        long[] run(Connection tx) throws SQLException;
    }

    private static long[] inTransaction(Connection lake, String type, TxWork work) throws SQLException {
        DuckDbSession session = new DuckDbSession(lake);
        String description = "index scrub of entity type " + type;
        for (int attempt = 1; ; attempt++) {
            try {
                long[][] out = new long[1][];
                session.inTransaction(description, tx -> out[0] = work.run(tx));
                return out[0];
            } catch (SQLException e) {
                if (!DuckDbErrors.isCommitConflict(e)) throw e;
                if (attempt >= ATTEMPTS) {
                    throw new ConflictException(("The change to entity type '%s' kept conflicting with concurrent writes "
                            + "after %d attempts; nothing was changed, retry later").formatted(type, attempt));
                }
                long delay = RETRY_BASE_DELAY_MS << (attempt - 1);
                log.info("{} conflicted with a concurrent write (attempt {}/{}), retrying in {} ms", description, attempt,
                        ATTEMPTS, delay);
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    private static String generalTable(String topic) {
        return "general_" + SchemaManager.normalize(topic);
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

    /** Whether {@code table} exists with a VARIANT {@code metadata} column (the only kind the index reads). */
    private static boolean variantMetadata(Connection conn, String table) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT data_type FROM duckdb_columns() WHERE database_name = 'lake'"
                + " AND schema_name = 'main' AND table_name = ? AND column_name = 'metadata'")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && "VARIANT".equalsIgnoreCase(rs.getString(1));
            }
        }
    }
}
