package com.joxette.recording;

import com.joxette.db.DuckDbSession;
import com.joxette.index.IndexedMetadata;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;

/**
 * Writes routed entity messages to their {@code lake.main.entity_{type}} cassette tables.
 *
 * <h2>Batch write</h2>
 * <p>{@link #writeBatch(List)} accepts the full list of {@code (routes, message)} pairs
 * for an entire {@link WriteBatch}, groups all rows by entity type across all messages,
 * and issues one multi-row INSERT per distinct entity type.  This replaces the previous
 * pattern of calling {@link #writeRoutes(List, KafkaMessage)} once per source Kafka
 * message, which issued N INSERTs for N messages even when all routes targeted the same
 * entity type.
 *
 * <h2>Per-message legacy API</h2>
 * <p>{@link #writeRoutes(List, KafkaMessage)} is retained for callers that process
 * messages individually, but {@link #writeBatch(List)} is preferred for bulk ingest.
 *
 * <h2>Headers</h2>
 * <p>Headers are stored as {@code STRUCT(key VARCHAR, value BLOB)[]} literals inlined
 * in the SQL — the same approach used by {@link CassetteBatchWriter} — because the
 * DuckDB JDBC driver cannot bind struct-array values via {@code setObject}.  Because
 * headers vary per message, the headers literal is computed per row.
 *
 * <p>Each instance owns a duplicated DuckDB connection so it does not contend
 * with the general-cassette writer or the compaction service on the shared connection.
 */
public class EntityCassetteBatchWriter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(EntityCassetteBatchWriter.class);

    private final Connection conn;
    /** entity type → its table's metadata column type. Drain VT only. */
    private final Map<String, MetadataColumn> metadataColumns = new HashMap<>();
    private final Map<String, Long> fallbackWarnings = MetadataColumn.newWarnMap();
    /** Per-row recorded_at; null = the batch's {@code Instant.now()}. */
    private final java.util.function.Function<KafkaMessage, Instant> recordedAtOf;

    public EntityCassetteBatchWriter(Connection sharedDuckDbConnection) throws SQLException {
        this(sharedDuckDbConnection, null);
    }

    /**
     * As {@link #EntityCassetteBatchWriter(Connection)} with each row's {@code recorded_at} taken from
     * {@code recordedAt} instead of one {@code Instant.now()} per batch (a benchmark seam: lakes built faster than
     * real time keep production's {@code recorded_at} partitioning). {@code null} keeps the default.
     */
    public EntityCassetteBatchWriter(Connection sharedDuckDbConnection,
                                     java.util.function.Function<KafkaMessage, Instant> recordedAt) throws SQLException {
        this.recordedAtOf = recordedAt;
        DuckDBConnection duckConn = sharedDuckDbConnection.unwrap(DuckDBConnection.class);
        this.conn = duckConn.duplicate();
        log.info("EntityCassetteBatchWriter ready");
    }

    // -------------------------------------------------------------------------
    // Batch API (preferred — one INSERT per entity type per WriteBatch)
    // -------------------------------------------------------------------------

    /**
     * Writes all entity routes across all messages in a {@link WriteBatch} in bulk.
     *
     * <p>Rows are grouped by entity type; one multi-row INSERT is issued per distinct
     * entity type regardless of how many source messages contributed routes to it.
     * This reduces N×T INSERTs (N messages × T entity types) to T INSERTs per batch.
     */
    public void writeBatch(List<WriteBatch.EntityWriteItem> items) throws SQLException {
        writeBatch(items, null);
    }

    /**
     * As {@link #writeBatch(List)}; with a {@code schema} each row's metadata is its message's index (spec 5.6),
     * bound per the entity table's column type with the same NULL fallbacks as
     * {@link CassetteBatchWriter#writeBatch(List, List, List, String)} (per entity-type statement).
     *
     * @return the rows stored (one per route), by metadata outcome
     */
    public IndexRowCounts writeBatch(List<WriteBatch.EntityWriteItem> items, String schema) throws SQLException {
        IndexRowCounts counts = new IndexRowCounts();
        if (items.isEmpty()) return counts;

        Timestamp recordedAt = Timestamp.from(Instant.now());

        // Group all (route, message) pairs by entity type across the whole batch
        // LinkedHashMap preserves insertion order for deterministic INSERT order
        Map<String, List<RouteWithMessage>> byType = new LinkedHashMap<>();
        for (WriteBatch.EntityWriteItem item : items) {
            for (EntityRoute route : item.routes()) {
                byType.computeIfAbsent(route.entityType(), k -> new ArrayList<>())
                      .add(new RouteWithMessage(route, item.message(), item.metadata()));
            }
        }

        for (Map.Entry<String, List<RouteWithMessage>> entry : byType.entrySet()) {
            counts.addAll(writeTypeRows(entry.getKey(), entry.getValue(), recordedAt, schema));
        }
        return counts;
    }

    private IndexRowCounts writeTypeRows(String entityType, List<RouteWithMessage> rows, Timestamp recordedAt,
                                         String schema) throws SQLException {
        String slot = schema != null ? MetadataColumn.slotSql(metadataColumn(entityType), schema) : "NULL";
        if (slot.equals("NULL")) return insert(entityType, rows, recordedAt, slot, false);
        try {
            return insert(entityType, rows, recordedAt, slot, true);
        } catch (SQLException e) {
            if (!MetadataColumn.retryWithNullMetadata(e)) throw e;
            IndexRowCounts fallback;
            try {
                fallback = insert(entityType, rows, recordedAt, "NULL", false);
            } catch (SQLException retry) {
                retry.addSuppressed(e);
                throw retry;
            }
            MetadataColumn.warnRateLimited(log, fallbackWarnings, "entity_" + entityType,
                    "Metadata index could not be written to lake.main.entity_{} ({} row(s) stored with NULL metadata): {}",
                    entityType, rows.size(), e.getMessage());
            return fallback;
        }
    }

    private IndexRowCounts insert(String entityType, List<RouteWithMessage> rows, Timestamp recordedAt, String slot,
                                  boolean bindMetadata) throws SQLException {
        String tbl = "lake.main.entity_" + entityType;

        // Build multi-row INSERT — headers inlined per row since they vary per message
        StringBuilder sql = new StringBuilder(
                "INSERT INTO " + tbl +
                " (recorded_at, entity_id, bucket, message_type, topic," +
                "  kafka_offset, kafka_partition, kafka_timestamp," +
                "  kafka_key, kafka_value, metadata, headers) ");
        if (bindMetadata) {
            // As in CassetteBatchWriter: the metadata expression appears once, over the VALUES rows' bound text
            sql.append("SELECT recorded_at, entity_id, bucket, message_type, topic, kafka_offset, kafka_partition,"
                    + " kafka_timestamp, kafka_key, kafka_value, ").append(slot).append(", headers FROM (VALUES ");
        } else {
            sql.append("VALUES ");
        }

        boolean first = true;
        for (RouteWithMessage rwm : rows) {
            if (!first) sql.append(',');
            first = false;
            String headersLiteral = CassetteBatchWriter.headersToStructLiteral(rwm.message().headers());
            sql.append("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ").append(bindMetadata ? "?" : "NULL").append(", ")
               .append(headersLiteral).append(')');
        }
        if (bindMetadata) {
            sql.append(") AS v(recorded_at, entity_id, bucket, message_type, topic, kafka_offset, kafka_partition,"
                    + " kafka_timestamp, kafka_key, kafka_value, md, headers)");
        }

        IndexRowCounts counts = new IndexRowCounts();
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int idx = 1;
            for (RouteWithMessage rwm : rows) {
                KafkaMessage msg = rwm.message();
                ps.setTimestamp(idx++, recordedAtOf == null ? recordedAt : Timestamp.from(recordedAtOf.apply(msg)));
                ps.setString(idx++, rwm.route().entityId());
                ps.setInt(idx++, rwm.route().entityBucket());
                ps.setString(idx++, rwm.route().messageType());
                ps.setString(idx++, msg.topic());
                ps.setLong(idx++, msg.offset());
                ps.setInt(idx++, msg.partition());
                ps.setTimestamp(idx++, new Timestamp(msg.timestampMs()));
                ps.setBytes(idx++, CassetteBatchWriter.keyBytes(msg.key()));
                ps.setBytes(idx++, msg.value());
                if (bindMetadata) {
                    IndexedMetadata bound = CassetteBatchWriter.bindMetadata(ps, idx++, rwm.metadata(), log,
                            fallbackWarnings, "entity_" + entityType);
                    counts.stored(bound, 1);
                    if (bound != null) counts.entityRowStored(rwm.route());
                } else {
                    counts.none(1);
                }
            }
            ps.executeUpdate();
        } catch (SQLException e) {
            // Same rationale as CassetteBatchWriter.writeBatch: this writer's connection
            // is cached and reused for every later batch, so a failure must not leave a
            // transaction open on it.
            DuckDbSession.rollbackQuietly(conn, "entity cassette write for entity_" + entityType);
            throw e;
        }
        log.debug("Wrote {} entity row(s) to entity_{}", rows.size(), entityType);
        return counts;
    }

    /** The entity table's metadata column type, looked up once per type (null while the table is not visible). */
    private MetadataColumn metadataColumn(String entityType) throws SQLException {
        MetadataColumn known = metadataColumns.get(entityType);
        if (known != null) return known;
        MetadataColumn found = MetadataColumn.of(conn, "entity_" + entityType);
        if (found != null) metadataColumns.put(entityType, found);
        return found;
    }

    // -------------------------------------------------------------------------
    // Per-message API (retained for compatibility)
    // -------------------------------------------------------------------------

    /**
     * Inserts all (route, message) pairs for a single Kafka message.
     *
     * <p>Prefer {@link #writeBatch(List)} for bulk ingest — it reduces the number
     * of DuckDB INSERTs from one-per-message to one-per-entity-type-per-batch.
     */
    public void writeRoutes(List<EntityRoute> routes, KafkaMessage message) throws SQLException {
        if (routes.isEmpty()) return;
        Timestamp recordedAt = Timestamp.from(Instant.now());
        List<RouteWithMessage> rows = new ArrayList<>(routes.size());
        for (EntityRoute r : routes) rows.add(new RouteWithMessage(r, message, null));
        // Group by entity type (usually just one type per message)
        Map<String, List<RouteWithMessage>> byType = new LinkedHashMap<>();
        for (RouteWithMessage rwm : rows) {
            byType.computeIfAbsent(rwm.route().entityType(), k -> new ArrayList<>()).add(rwm);
        }
        for (Map.Entry<String, List<RouteWithMessage>> entry : byType.entrySet()) {
            writeTypeRows(entry.getKey(), entry.getValue(), recordedAt, null);
        }
    }

    // -------------------------------------------------------------------------

    private record RouteWithMessage(EntityRoute route, KafkaMessage message, IndexedMetadata metadata) {}

    @Override
    public void close() throws SQLException {
        conn.close();
    }
}
