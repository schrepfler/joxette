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
import java.util.Set;

/**
 * Spec 8.3: the index on general rows must not name entity ids whose entity rows were removed, or entity filters and
 * {@code find=entity:} on topic sources (arm I) would keep matching them while today's probes (arm F) no longer do.
 * Besides the GDPR delete and entity retention (task C3b), two paths remove a type's entity rows wholesale:
 * <ul>
 *   <li><b>entity truncate</b> ({@link #truncateEntityCassette}): in the transaction that deletes the entity rows,
 *       and on its snapshot, the general rows at their {@code (topic, kafka_partition, kafka_offset)} that still name
 *       the type get {@code metadata = NULL} (every copy of the message; per topic, bounded by that topic's entity
 *       rows' {@code kafka_timestamp} range). The DELETE removes exactly the entity rows of that snapshot, so a batch
 *       committed meanwhile keeps both its general row's index and its entity row (or the commit conflicts and is
 *       retried);</li>
 *   <li><b>entity-type delete</b> ({@link #scrubThenDrop}): every general row naming the type, in the topics of its
 *       entity rows and the topics it was mapped from, with no time bound, then the DROP while the locks are held (so a
 *       type recreated under the same name doesn't inherit stale ids).</li>
 * </ul>
 * Only rows still naming the type are touched (a repeat finds nothing), and only general tables whose {@code metadata}
 * is VARIANT (others are never read through the index) of topics with a written stamp ({@link IndexedTopics}): a
 * topic the index never wrote to is neither locked nor scanned (stamps registered by reloads with
 * {@code joxette.index.enabled=false} don't count), so while the index has never been enabled these paths only delete.
 * Compaction's locks are taken for the entity type and, up front, for the general tables of the type's entity-row topics and mapped topics (409 when a merge holds one); a
 * table the transaction finds beyond those (a topic newly routed to the type) is locked before it is rewritten, or the
 * request fails with 409. The work runs on its own {@code duplicate()} of the shared connection ({@code http_timeout}
 * 30 s), never holding the shared monitor across the rewrite; a commit conflict with a concurrent append is retried
 * ({@link #ATTEMPTS}), then 409 with nothing changed. It doesn't use the write channel's drain: these rewrites can be
 * large and would stall the recorders.
 *
 * <p>It also runs the GDPR erasure's first step ({@link #eraseUnlessIndexed}): when no topic with a written stamp needs a scrub, the
 * erasure is a DELETE on this service's own connection, never on the drain.
 */
@Service
public class EntityIndexScrubService implements org.springframework.context.ApplicationEventPublisherAware {

    private static final Logger log = LoggerFactory.getLogger(EntityIndexScrubService.class);

    static final int ATTEMPTS = 5;
    private static final long RETRY_BASE_DELAY_MS = 100;
    /** {@code http_timeout} (seconds) of the scrub's connection, as for the write channel's maintenance connection. */
    static final int HTTP_TIMEOUT_SECONDS = 30;

    /** A SQL action run while the locks are held. */
    @FunctionalInterface
    public interface SqlAction {
        void run() throws SQLException;
    }

    private final Connection duckDB;
    private final CompactionLockManager compactionLocks;
    /** Test seam: runs after the up-front locks are taken, before the transaction starts. */
    private volatile Runnable beforeTransactionHook;
    /** Tells caches of the type's rows (SOL preview pages) when a truncate or type delete ends; null without Spring. */
    private volatile org.springframework.context.ApplicationEventPublisher events;

    @Override
    public void setApplicationEventPublisher(org.springframework.context.ApplicationEventPublisher events) {
        this.events = events;
    }

    public EntityIndexScrubService(Connection duckDB, CompactionLockManager compactionLocks) {
        this.duckDB = duckDB;
        this.compactionLocks = compactionLocks;
    }

    void setBeforeTransactionHook(Runnable hook) {
        this.beforeTransactionHook = hook;
    }

    /**
     * {@code DELETE FROM entity_<type>} with the general rows of the deleted rows' messages scrubbed in the same
     * transaction. {@code mappedTopics}: the topics the type is mapped from (their general tables are locked up front).
     *
     * @return entity rows deleted
     */
    public long truncateEntityCassette(String type, Collection<String> mappedTopics) throws SQLException {
        return truncateEntityCassette(type, mappedTopics, null);
    }

    /**
     * {@link #truncateEntityCassette(String, Collection)}, then {@code afterDelete} (null: nothing) once the delete
     * committed, while the locks are still held: the truncation watermark is written there, so no re-route chunk can
     * take the locks between the delete and the watermark (and miss it). An exception from {@code afterDelete}
     * propagates after the locks are released; the delete stays committed.
     */
    public long truncateEntityCassette(String type, Collection<String> mappedTopics, SqlAction afterDelete)
            throws SQLException {
        SchemaManager.validateEntityType(type);
        long[] counts = run(type, mappedTopics, true, false, afterDelete);
        log.info("Truncated entity cassette for type '{}': {} rows deleted, index metadata cleared on {} general row(s)",
                type, counts[1], counts[0]);
        return counts[1];
    }

    /**
     * Scrubs every general row naming {@code type} (topics of its entity rows and {@code mappedTopics}), then runs
     * {@code drop} (the table's DROP) while the locks are still held.
     */
    public void scrubThenDrop(String type, Collection<String> mappedTopics, SqlAction drop) throws SQLException {
        scrubThenDrop(type, mappedTopics, false, drop);
    }

    /**
     * {@link #scrubThenDrop(String, Collection, SqlAction)}; with {@code everyGeneralTable} the scrub covers every
     * general table with VARIANT metadata, not only the topics of the entity rows and mappings. For a repeat after the
     * config is gone: its mappings are lost, and the entity table may be empty (truncated) while general rows still
     * name the type (quarantined writes, in-flight batches).
     */
    public void scrubThenDrop(String type, Collection<String> mappedTopics, boolean everyGeneralTable, SqlAction drop)
            throws SQLException {
        SchemaManager.validateEntityType(type);
        long[] counts = run(type, mappedTopics, false, everyGeneralTable, drop);
        log.info("Entity type '{}' deleted: index metadata cleared on {} general row(s) naming it", type, counts[0]);
    }

    /** Whether {@code lake.main.entity_<type>} exists. */
    public boolean entityTableExists(String type) throws SQLException {
        SchemaManager.validateEntityType(type);
        synchronized (duckDB) {
            return lakeTableExists(duckDB, "entity_" + type);
        }
    }

    private long[] run(String type, Collection<String> mappedTopics, boolean truncate, boolean everyGeneralTable,
                       SqlAction after)
            throws SQLException {
        String entityTarget = CompactionLockManager.targetForEntityType(type);
        if (!compactionLocks.tryAcquireExclusive(entityTarget)) throw ConflictException.compactionInProgress(entityTarget);
        List<String> held = new ArrayList<>(List.of(entityTarget));
        try (Connection lake = duckDB.unwrap(DuckDBConnection.class).duplicate()) {
            try (Statement st = lake.createStatement()) {
                st.execute("SET http_timeout = " + HTTP_TIMEOUT_SECONDS);
            }
            Set<String> upFront;
            synchronized (lake) {
                upFront = new LinkedHashSet<>(tablesOf(lake, entityTopics(lake, type).keySet()));
                upFront.addAll(tablesOf(lake, mappedTopics));
                if (everyGeneralTable) upFront.addAll(allGeneralTables(lake));
                upFront.retainAll(IndexedTopics.stampedGeneralTables(lake));   // the transaction re-checks
            }
            for (String table : upFront) lock(table, held);
            Runnable hook = beforeTransactionHook;
            if (hook != null) hook.run();
            long[] counts = inTransaction(lake, type, tx -> {
                long[] c = new long[2];
                Map<String, OffsetDateTime[]> topics = entityTopics(tx, type);   // this transaction's snapshot
                Set<String> stamped = IndexedTopics.stampedGeneralTables(tx);   // read after the lake: see IndexedTopics
                if (truncate) {
                    for (Map.Entry<String, OffsetDateTime[]> t : topics.entrySet()) {
                        String table = generalTable(t.getKey());
                        if (!stamped.contains(table) || !variantMetadata(tx, table)) continue;
                        lock(table, held);
                        c[0] += scrubPositions(tx, type, t.getKey(), table, t.getValue());
                    }
                    try (Statement st = tx.createStatement()) {
                        c[1] = st.executeUpdate("DELETE FROM lake.main.entity_" + type);
                    }
                } else {
                    Set<String> topicSet = new LinkedHashSet<>(topics.keySet());
                    topicSet.addAll(mappedTopics);
                    Set<String> tables = new LinkedHashSet<>(tablesOf(tx, topicSet));
                    if (everyGeneralTable) tables.addAll(allGeneralTables(tx));
                    tables.retainAll(stamped);
                    for (String table : tables) {
                        lock(table, held);
                        c[0] += scrubAll(tx, type, table);
                    }
                }
                return c;
            });
            if (after != null) after.run();
            return counts;
        } finally {
            held.forEach(compactionLocks::releaseExclusive);
            // successful or not: a failed truncate may still have committed its delete
            com.joxette.erasure.EntityRowsRemoved.publish(events, type);
        }
    }

    /** Compaction's lock for a general table, once per request; 409 when a merge holds it. */
    private void lock(String table, List<String> held) throws SQLException {
        String target = CompactionLockManager.targetForLakeTable(table).orElseThrow();
        if (held.contains(target)) return;
        if (!compactionLocks.tryAcquireExclusive(target)) throw ConflictException.compactionInProgress(target);
        held.add(target);
    }

    /** Topic → {min, max kafka_timestamp} of {@code entity_<type>}'s rows (empty when the table doesn't exist). */
    private static Map<String, OffsetDateTime[]> entityTopics(Connection conn, String type) throws SQLException {
        Map<String, OffsetDateTime[]> topics = new LinkedHashMap<>();
        if (!lakeTableExists(conn, "entity_" + type)) return topics;
        try (PreparedStatement ps = conn.prepareStatement("SELECT topic, min(kafka_timestamp), max(kafka_timestamp) FROM"
                + " lake.main.entity_" + type + " GROUP BY topic ORDER BY topic");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                topics.put(rs.getString(1), new OffsetDateTime[]{rs.getObject(2, OffsetDateTime.class),
                        rs.getObject(3, OffsetDateTime.class)});
            }
        }
        return topics;
    }

    /** Every {@code lake.main.general_*} table with VARIANT metadata. */
    private static List<String> allGeneralTables(Connection conn) throws SQLException {
        List<String> tables = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT t.table_name FROM duckdb_tables() t JOIN duckdb_columns() c"
                + " ON c.database_name = t.database_name AND c.schema_name = t.schema_name AND c.table_name = t.table_name"
                + " WHERE t.database_name = 'lake' AND t.schema_name = 'main' AND starts_with(t.table_name, 'general_')"
                + " AND c.column_name = 'metadata' AND upper(c.data_type) = 'VARIANT' ORDER BY t.table_name");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String table = rs.getString(1);
                if (table.matches("general_[a-z0-9_]+")) tables.add(table);
            }
        }
        return tables;
    }

    /** The existing VARIANT-metadata general tables of {@code topics}, deduplicated. */
    private static List<String> tablesOf(Connection conn, Collection<String> topics) throws SQLException {
        Set<String> tables = new LinkedHashSet<>();
        for (String topic : topics) tables.add(generalTable(topic));
        List<String> out = new ArrayList<>();
        for (String table : tables) {
            if (variantMetadata(conn, table)) out.add(table);
        }
        return out;
    }

    /**
     * {@code metadata = NULL} on the rows of {@code table} at the positions of {@code entity_<type>}'s rows of
     * {@code topic} (every copy), within their {@code kafka_timestamp} range, that still name the type.
     */
    static long scrubPositions(Connection conn, String type, String topic, String table, OffsetDateTime[] range)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("UPDATE lake.main." + table + " g SET metadata = NULL"
                + com.joxette.db.SchemaManager.clearIxStampAssignment(conn, table)
                + " FROM (SELECT DISTINCT kafka_partition, kafka_offset FROM lake.main.entity_" + type
                + " WHERE topic = ?) x WHERE g.kafka_partition = x.kafka_partition AND g.kafka_offset = x.kafka_offset"
                + " AND g.kafka_timestamp BETWEEN ? AND ? AND g.metadata IS NOT NULL"
                + " AND g.metadata.entities." + type + " IS NOT NULL")) {
            ps.setString(1, topic);
            ps.setObject(2, range[0]);
            ps.setObject(3, range[1]);
            return ps.executeUpdate();
        }
    }

    /** {@code metadata = NULL} on every row of {@code table} that names the type. */
    static long scrubAll(Connection conn, String type, String table) throws SQLException {
        String ix = com.joxette.db.SchemaManager.clearIxStampAssignment(conn, table);
        try (Statement st = conn.createStatement()) {
            return st.executeUpdate("UPDATE lake.main." + table + " SET metadata = NULL" + ix + " WHERE metadata IS NOT NULL"
                    + " AND metadata.entities." + type + " IS NOT NULL");
        }
    }

    @FunctionalInterface
    private interface TxWork<T> {
        T run(Connection tx) throws SQLException;
    }

    private static long[] inTransaction(Connection lake, String type, TxWork<long[]> work) throws SQLException {
        return inTransaction(lake, "index scrub of entity type " + type, work, () -> {
            throw new ConflictException(("The change to entity type '%s' kept conflicting with concurrent writes "
                    + "after %d attempts; nothing was changed, retry later").formatted(type, ATTEMPTS));
        });
    }

    /** What to do once every attempt lost its commit race: return a value or throw. */
    @FunctionalInterface
    private interface Exhausted<T> {
        T get() throws SQLException;
    }

    /** {@code work} in one transaction, retried ({@link #ATTEMPTS}) while its commit conflicts. */
    private static <T> T inTransaction(Connection lake, String description, TxWork<T> work, Exhausted<T> exhausted)
            throws SQLException {
        DuckDbSession session = new DuckDbSession(lake);
        for (int attempt = 1; ; attempt++) {
            try {
                List<T> out = new ArrayList<>(1);
                session.inTransaction(description, tx -> out.add(work.run(tx)));
                return out.getFirst();
            } catch (SQLException e) {
                if (!DuckDbErrors.isCommitConflict(e)) throw e;
                if (attempt >= ATTEMPTS) return exhausted.get();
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

    // -------------------------------------------------------------------------
    // GDPR erasure, first step
    // -------------------------------------------------------------------------

    /**
     * What {@link #eraseUnlessIndexed} did: the entity rows deleted ({@link #done()}), or nothing, because general
     * tables need a scrub ({@code tablesToScrub}) or every attempt lost its commit race ({@code conflicted}).
     */
    public record Erasure(long deleted, List<String> tablesToScrub, boolean conflicted) {
        public boolean done() {
            return !conflicted && tablesToScrub.isEmpty();
        }
    }

    /**
     * The GDPR erasure when no general row can name the id: in one transaction on this service's own
     * {@code duplicate()}, finds the topics of the id's entity rows; unless one of them is stamped
     * ({@link IndexedTopics}) and has a general table, deletes the id's rows. Otherwise changes nothing and returns the
     * general tables the erasure must scrub (on the write channel's drain). No statement is pruned to the id's bucket
     * (an erasure must also remove rows written under an earlier bucket count). A commit conflict is retried ({@link #ATTEMPTS}); after
     * that nothing changed and the result is {@code conflicted}. The caller holds compaction's lock for the type.
     */
    public Erasure eraseUnlessIndexed(String type, String entityId) throws SQLException {
        SchemaManager.validateEntityType(type);
        String description = "GDPR delete of an entity_" + type + " id";
        try (Connection lake = duckDB.unwrap(DuckDBConnection.class).duplicate()) {
            try (Statement st = lake.createStatement()) {
                st.execute("SET http_timeout = " + HTTP_TIMEOUT_SECONDS);
            }
            synchronized (lake) {
                return inTransaction(lake, description, tx -> {
                    List<String> tables = generalTablesToScrub(tx, type, entityId);
                    if (!tables.isEmpty()) return new Erasure(0, tables, false);
                    try (PreparedStatement ps = tx.prepareStatement(
                            "DELETE FROM lake.main.entity_" + type + " WHERE entity_id = ?")) {
                        ps.setString(1, entityId);
                        return new Erasure(ps.executeUpdate(), List.of(), false);
                    }
                }, () -> new Erasure(0, List.of(), true));
            }
        }
    }

    /**
     * The existing general tables of the id's entity-row topics that have a written stamp (stamps read after the lake: see
     * {@link IndexedTopics}). The type must be validated.
     */
    public static List<String> generalTablesToScrub(Connection conn, String type, String entityId)
            throws SQLException {
        List<String> topics = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT DISTINCT topic FROM lake.main.entity_" + type
                + " WHERE entity_id = ? ORDER BY topic")) {
            ps.setString(1, entityId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) topics.add(rs.getString(1));
            }
        }
        Set<String> stamped = IndexedTopics.stampedTopics(conn);
        List<String> tables = new ArrayList<>();
        for (String topic : topics) {
            String table = generalTable(topic);
            if (stamped.contains(topic) && !tables.contains(table) && lakeTableExists(conn, table)) tables.add(table);
        }
        return tables;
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
