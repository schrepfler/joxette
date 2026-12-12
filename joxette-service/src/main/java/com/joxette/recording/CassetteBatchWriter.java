package com.joxette.recording;

import com.joxette.db.DuckDbSession;
import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Writes batches of Kafka records to the DuckLake general cassette table for a
 * single topic: {@code lake.main.general_{topic}}.
 *
 * <p>The table schema is managed by {@link com.joxette.db.SchemaManager}.
 * This class assumes the table already exists (created at startup) and only
 * performs INSERT operations.
 *
 * <p>Each instance owns a duplicated DuckDB connection so that concurrent
 * per-topic writers do not contend on the shared {@code Connection} bean.
 * DuckDB serialises concurrent writers internally.
 *
 * <p>Headers are stored as a {@code STRUCT(key VARCHAR, value VARCHAR)[]} array.
 * Header values are decoded as UTF-8 on write; non-UTF-8 binary values are
 * base64-encoded so the round-trip is lossless.
 */
public class CassetteBatchWriter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(CassetteBatchWriter.class);

    private final String topic;
    private final String qualifiedTable;
    private final Connection conn;
    /** The table's metadata column type; null until the table is visible. Drain VT only. */
    private MetadataColumn metadataColumn;
    private final Map<String, Long> fallbackWarnings = MetadataColumn.newWarnMap();
    /** Runs each INSERT; a test seam for injecting failures. */
    private final Execution execution;
    /** Per-row recorded_at; null = the batch's {@code Instant.now()}. */
    private final java.util.function.Function<ConsumerRecord<String, byte[]>, Instant> recordedAtOf;
    /**
     * The row's {@code ix_stamp}: the stored metadata's stamp when it is non-NULL and nothing in it is skipped, else NULL
     * (index off, NULL-metadata retry, skipped fields).
     */
    public static String ixStampOf(IndexedMetadata stored) {
        return stored != null && stored.issues().isEmpty() ? stored.stamp() : null;
    }

    /** Whether the table has {@code ix_stamp}; null until checked (or the table is not visible yet). Drain VT only. */
    private Boolean ixStampPresent;
    /** Runs the {@code ALTER TABLE} that adds {@code ix_stamp}; a test seam for making it fail. */
    DdlRunner ddlRunner = this::runDdl;

    /** Runs one DDL statement. */
    @FunctionalInterface
    interface DdlRunner {
        void run(String sql) throws SQLException;
    }

    private void runDdl(String sql) throws SQLException {
        try (java.sql.Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    /**
     * Checks the table for {@code ix_stamp} and adds it when missing (a table the startup migration could not alter, or
     * one an older node created later). If it is still missing, the INSERT omits the column (rows read through arm F,
     * still exact) and one WARN is logged. A table not visible yet leaves the state unknown (assumed present).
     */
    private boolean ixStampPresent(boolean recheck) throws SQLException {
        if (ixStampPresent != null && !recheck) return ixStampPresent;
        boolean present = hasIxStamp();
        if (!present && hasMetadataColumn()) {
            try {
                ddlRunner.run("ALTER TABLE " + qualifiedTable + " ADD COLUMN IF NOT EXISTS "
                        + SchemaManager.IX_STAMP_COLUMN + " VARCHAR");
            } catch (SQLException e) {
                log.debug("Could not add {} to {}: {}", SchemaManager.IX_STAMP_COLUMN, qualifiedTable, e.getMessage());
            }
            present = hasIxStamp();
            if (!present) {
                MetadataColumn.warnRateLimited(log, fallbackWarnings, qualifiedTable + "#ix_stamp",
                        "{} has no {} column and it could not be added; rows are written without it (read through the decode arm)",
                        qualifiedTable, SchemaManager.IX_STAMP_COLUMN);
            }
        } else if (!present) {
            return true; // table not visible yet: decide at the next batch
        }
        ixStampPresent = present;
        return present;
    }

    private boolean hasIxStamp() throws SQLException {
        return hasColumn(SchemaManager.IX_STAMP_COLUMN);
    }

    private boolean hasMetadataColumn() throws SQLException {
        return hasColumn("metadata");
    }

    private boolean hasColumn(String column) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ? AND column_name = ?")) {
            ps.setString(1, qualifiedTable.substring(qualifiedTable.lastIndexOf('.') + 1));
            ps.setString(2, column);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    private static boolean ixStampBinderError(SQLException e) {
        String m = e.getMessage();
        return m != null && m.startsWith("Binder Error") && m.contains(SchemaManager.IX_STAMP_COLUMN);
    }

    /** Executes one prepared INSERT. */
    @FunctionalInterface
    interface Execution {
        void execute(PreparedStatement ps) throws SQLException;
    }

    public CassetteBatchWriter(String topic, Connection sharedDuckDbConnection) throws SQLException {
        this(topic, sharedDuckDbConnection, PreparedStatement::executeUpdate, null);
    }

    /**
     * As {@link #CassetteBatchWriter(String, Connection)} with each row's {@code recorded_at} taken from
     * {@code recordedAt} instead of one {@code Instant.now()} per batch (a benchmark seam: lakes built faster than
     * real time keep production's {@code epoch_day(recorded_at)} partitioning). {@code null} keeps the default.
     */
    public CassetteBatchWriter(String topic, Connection sharedDuckDbConnection,
                               java.util.function.Function<ConsumerRecord<String, byte[]>, Instant> recordedAt)
            throws SQLException {
        this(topic, sharedDuckDbConnection, PreparedStatement::executeUpdate, recordedAt);
    }

    CassetteBatchWriter(String topic, Connection sharedDuckDbConnection, Execution execution) throws SQLException {
        this(topic, sharedDuckDbConnection, execution, null);
    }

    CassetteBatchWriter(String topic, Connection sharedDuckDbConnection, Execution execution,
                                java.util.function.Function<ConsumerRecord<String, byte[]>, Instant> recordedAt)
            throws SQLException {
        this.execution = execution;
        this.recordedAtOf = recordedAt;
        this.topic = topic;
        this.qualifiedTable = "lake.main.general_" + normalizeTopicName(topic);
        // Duplicate the connection — each writer runs on its own virtual thread.
        DuckDBConnection duckConn = sharedDuckDbConnection.unwrap(DuckDBConnection.class);
        this.conn = duckConn.duplicate();
        log.info("CassetteBatchWriter ready for topic '{}' → {}", topic, qualifiedTable);
    }

    // -----------------------------------------------------------------------
    // Batch write
    // -----------------------------------------------------------------------

    /**
     * Bulk-inserts {@code batch} into the general cassette table in a single JDBC
     * batch execution, with NULL metadata.  Callers should commit Kafka offsets only
     * after this method returns without throwing.
     *
     * @param batch        the Kafka consumer records to write
     * @param messageTypes parallel list of {@code message_type} labels (same size as
     *                     {@code batch}); individual entries may be {@code null} when
     *                     no {@code topic_message_type_matchers} row matched
     */
    public void writeBatch(List<ConsumerRecord<String, byte[]>> batch,
                           List<String> messageTypes) throws SQLException {
        writeBatch(batch, messageTypes, null, null);
    }

    /**
     * As {@link #writeBatch(List, List)}, plus the metadata index: with a {@code schema} (the batch's
     * {@link com.joxette.index.TopicIndexPlan} schema) each row's metadata is bound per the table's column type (see
     * {@link MetadataColumn}): {@code from_json(md, '<schema>')::VARIANT} into a VARIANT column (any other column type
     * keeps NULL), NULL for a row without metadata. Without a schema the statement is exactly the unindexed one ({@code NULL} literal).
     *
     * <p>A metadata error never fails the batch: a row whose bind fails is stored with NULL metadata, and when the
     * statement fails with an error metadata can cause ({@link MetadataColumn#retryWithNullMetadata}: non-transient, not
     * a catalog/constraint error) it is retried once with NULL metadata for every row; if that also fails, its error is
     * thrown (the original one suppressed). Transient/unknown errors propagate unchanged, so the channel's retry loop
     * writes the metadata on its next attempt. Rows stored NULL count as
     * {@code none} and are WARNed about at most once per 10 minutes.
     *
     * @return the rows stored, by metadata outcome
     */
    public IndexRowCounts writeBatch(List<ConsumerRecord<String, byte[]>> batch, List<String> messageTypes,
                                     List<IndexedMetadata> metadata, String schema) throws SQLException {
        IndexRowCounts counts = new IndexRowCounts();
        if (batch.isEmpty()) return counts;
        String slot = schema != null && metadata != null ? MetadataColumn.slotSql(metadataColumn(), schema) : "NULL";
        if (slot.equals("NULL")) {
            insert(batch, messageTypes, null, slot, counts);
            return counts;
        }
        try {
            insert(batch, messageTypes, metadata, slot, counts);
            return counts;
        } catch (SQLException e) {
            if (!MetadataColumn.retryWithNullMetadata(e)) throw e;
            IndexRowCounts fallback = new IndexRowCounts();
            try {
                insert(batch, messageTypes, null, "NULL", fallback);
            } catch (SQLException retry) {
                retry.addSuppressed(e);
                throw retry;
            }
            MetadataColumn.warnRateLimited(log, fallbackWarnings, qualifiedTable,
                    "Metadata index could not be written to {} ({} row(s) stored with NULL metadata): {}",
                    qualifiedTable, batch.size(), e.getMessage());
            return fallback;
        }
    }

    /** One multi-row INSERT; {@code metadata} null = the {@code slot} is the NULL literal. */
    private void insert(List<ConsumerRecord<String, byte[]>> batch, List<String> messageTypes,
                        List<IndexedMetadata> metadata, String slot, IndexRowCounts counts) throws SQLException {
        boolean withIx = ixStampPresent(false);
        try {
            insert(batch, messageTypes, metadata, slot, counts, withIx);
        } catch (SQLException e) {
            // The table changed under the writer: look again once, never let ix_stamp fail (or quarantine) the batch.
            if (!ixStampBinderError(e)) throw e;
            boolean now = ixStampPresent(true);
            try {
                insert(batch, messageTypes, metadata, slot, counts, now);
            } catch (SQLException retry) {
                retry.addSuppressed(e);
                throw retry;
            }
        }
    }

    private void insert(List<ConsumerRecord<String, byte[]>> batch, List<String> messageTypes,
                        List<IndexedMetadata> metadata, String slot, IndexRowCounts counts, boolean withIx)
            throws SQLException {
        String ixCol = withIx ? ", " + SchemaManager.IX_STAMP_COLUMN : "";
        // headers column is STRUCT(key VARCHAR, value VARCHAR)[] — pass a DuckDB struct-array
        // literal inline using DuckDB's list/struct syntax so the driver doesn't attempt a
        // VARCHAR cast. One row of parameters per record: 7 bound params (+1 for metadata).
        StringBuilder sql = new StringBuilder(
                "INSERT INTO " + qualifiedTable +
                " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp," +
                "  kafka_key, kafka_value, metadata, headers, message_type" + ixCol + ") ");
        if (metadata != null) {
            // The metadata expression (with its schema literal) appears once, over the VALUES rows' bound text
            sql.append("SELECT recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, ")
               .append(slot).append(", headers, message_type").append(ixCol).append(" FROM (VALUES ");
        } else {
            sql.append("VALUES ");
        }

        Timestamp now = Timestamp.from(Instant.now());
        for (int i = 0; i < batch.size(); i++) {
            if (i > 0) sql.append(',');
            sql.append("(?, ?, ?, ?, ?, ?, ").append(metadata != null ? "?" : "NULL").append(", ")
               .append(headersToStructLiteral(batch.get(i)))
               .append(withIx ? ", ?, ?)" : ", ?)");
        }
        if (metadata != null) {
            sql.append(") AS v(recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value,"
                    + " md, headers, message_type" + ixCol + ')');
        }

        IndexRowCounts written = new IndexRowCounts();
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int idx = 1;
            for (int i = 0; i < batch.size(); i++) {
                ConsumerRecord<String, byte[]> record = batch.get(i);
                ps.setTimestamp(idx++, recordedAtOf == null ? now : Timestamp.from(recordedAtOf.apply(record)));
                ps.setLong(idx++, record.offset());
                ps.setInt(idx++, record.partition());
                ps.setTimestamp(idx++, new Timestamp(record.timestamp()));
                ps.setBytes(idx++, keyBytes(record.key()));
                ps.setBytes(idx++, record.value());
                IndexedMetadata stored = null;
                if (metadata != null) {
                    IndexedMetadata bound = bindMetadata(ps, idx++, metadata.get(i));
                    written.stored(bound, 1);
                    if (bound != null) written.generalRowStored(i);
                    stored = bound;
                } else {
                    written.none(1);
                }
                ps.setString(idx++, messageTypes.get(i));
                if (withIx) {
                    String ixStamp = ixStampOf(stored);
                    if (ixStamp == null) ps.setNull(idx++, Types.VARCHAR);
                    else ps.setString(idx++, ixStamp);
                }
            }
            execution.execute(ps);
        } catch (SQLException e) {
            // This writer's connection is long-lived and reused for every later batch of
            // this topic, so a failure that leaves a transaction open on it would wedge
            // the topic permanently (and be retried forever as "transient"). Roll back on
            // the way out so the next batch starts from a clean connection.
            DuckDbSession.rollbackQuietly(conn, "general cassette write for topic '" + topic + "'");
            throw e;
        }
        counts.addAll(written);
        log.debug("Wrote batch of {} records to {}", batch.size(), qualifiedTable);
    }

    /** Binds one row's metadata; a bind that fails stores NULL. Returns what is stored (null = NULL). */
    private IndexedMetadata bindMetadata(PreparedStatement ps, int idx, IndexedMetadata md) throws SQLException {
        return bindMetadata(ps, idx, md, log, fallbackWarnings, qualifiedTable);
    }

    static IndexedMetadata bindMetadata(PreparedStatement ps, int idx, IndexedMetadata md, Logger log,
                                        Map<String, Long> warnings, String table) throws SQLException {
        if (md == null || md.json() == null) {
            ps.setNull(idx, Types.VARCHAR);
            return null;
        }
        try {
            ps.setString(idx, md.json());
            return md;
        } catch (SQLException | RuntimeException e) {
            ps.setNull(idx, Types.VARCHAR);
            MetadataColumn.warnRateLimited(log, warnings, table,
                    "Metadata index of one row could not be bound for {} (stored NULL): {}", table, e.getMessage());
            return null;
        }
    }

    /** The table's metadata column type (looked up once; a table not visible yet is looked up again next time). */
    private MetadataColumn metadataColumn() throws SQLException {
        if (metadataColumn == null) {
            MetadataColumn found = MetadataColumn.of(conn, "general_" + normalizeTopicName(topic));
            if (found == null) return null;
            metadataColumn = found;
            if (found == MetadataColumn.OTHER) {
                log.info("{} has a non-VARIANT metadata column; the metadata index is not written to it (rows count as none)",
                        qualifiedTable);
            }
        }
        return metadataColumn;
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /**
     * The key as stored in the {@code kafka_key} BLOB column: its UTF-8 bytes, NULL for a NULL key. Binding the key
     * with {@code setString} instead is a VARCHAR -> BLOB cast that decodes {@code \xHH} escapes, so a key with a
     * backslash was mangled and a non-ASCII key or a dangling backslash failed the whole batch.
     */
    static byte[] keyBytes(String key) {
        return key == null ? null : key.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Replaces characters that are not valid in a DuckDB identifier with
     * underscores, and lowercases the result.
     */
    static String normalizeTopicName(String topic) {
        return topic.toLowerCase().replaceAll("[^a-z0-9_]", "_");
    }

    /**
     * Serialises the headers of a {@link ConsumerRecord} as a DuckDB
     * {@code STRUCT(key VARCHAR, value VARCHAR)[]} literal inlined in SQL.
     *
     * <p>Header values are decoded as UTF-8. Values that are not valid UTF-8
     * (binary payloads) are base64-encoded so no data is lost.
     */
    static String headersToStructLiteral(ConsumerRecord<String, byte[]> record) {
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (Header h : record.headers()) {
            if (!first) sb.append(", ");
            first = false;
            appendHeaderEntry(sb, h.key(), h.value());
        }
        return sb.append(']').toString();
    }

    /**
     * Serialises a {@link com.joxette.replay.KafkaMessage.Header} list as a DuckDB
     * {@code STRUCT(key VARCHAR, value VARCHAR)[]} literal inlined in SQL.
     *
     * <p>Shared with {@link EntityCassetteBatchWriter}.
     *
     * <p>Header values are decoded as UTF-8. Values that are not valid UTF-8
     * (binary payloads) are base64-encoded so no data is lost.
     */
    static String headersToStructLiteral(List<com.joxette.replay.KafkaMessage.Header> headers) {
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (com.joxette.replay.KafkaMessage.Header h : headers) {
            if (!first) sb.append(", ");
            first = false;
            appendHeaderEntry(sb, h.key(), h.value());
        }
        return sb.append(']').toString();
    }

    /**
     * Appends one {@code {'key': '...', 'value': '...'}} VARCHAR struct entry.
     *
     * <p>The value bytes are decoded as UTF-8. If decoding fails (binary payload),
     * the bytes are base64-encoded instead. See {@link #varcharLiteral} for how the
     * key and value are made safe as SQL literals.
     */
    private static void appendHeaderEntry(StringBuilder sb, String key, byte[] value) {
        sb.append("{'key': ").append(varcharLiteral(key))
          .append(", 'value': ").append(varcharLiteral(decodeHeaderValue(value)))
          .append('}');
    }

    /**
     * A VARCHAR SQL expression for {@code s}: single quotes doubled, and each NUL written
     * as {@code chr(0)} concatenated outside the quotes.
     *
     * <p>A raw NUL inside the literal ends the statement early in the native driver
     * ("Parser Error: unterminated quoted string"), a non-retryable error that got the
     * whole batch — other producers' records included — quarantined and skipped. Binding
     * header keys/values as parameters avoids that too but measured ~2.5x slower on a
     * 10k-row batch, and NUL is the only character that needs it, so it gets this
     * special case instead.
     */
    static String varcharLiteral(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2).append('\'');
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            if (ch == '\'') sb.append("''");
            else if (ch == '\u0000') sb.append("' || chr(0) || '");
            else sb.append(ch);
        }
        return sb.append('\'').toString();
    }

    /**
     * Decodes header value bytes as UTF-8.  Falls back to base64 for non-UTF-8 binary values.
     *
     * <p>Uses the decoder's CharBuffer output directly to avoid the double-allocation that
     * occurs when first decoding to validate and then constructing a separate String.
     */
    public static String decodeHeaderValue(byte[] bytes) {
        if (bytes == null || bytes.length == 0) return "";
        try {
            return java.nio.charset.StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                    .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                    .decode(java.nio.ByteBuffer.wrap(bytes))
                    .toString();
        } catch (java.nio.charset.CharacterCodingException e) {
            // Binary payload — base64-encode so it survives the VARCHAR round-trip
            return java.util.Base64.getEncoder().encodeToString(bytes);
        }
    }

    @Override
    public void close() throws SQLException {
        conn.close();
    }
}
