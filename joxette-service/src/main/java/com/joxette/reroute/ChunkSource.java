package com.joxette.reroute;

import com.joxette.db.SchemaManager;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.TopicReplayService;
import com.joxette.timeline.StreamSql;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Reads one chunk of a planned segment on the reroute connection: its source messages (spec 11.3) and what storage
 * holds for it ({@link StoredRows}).
 *
 * <p>Messages are rebuilt from stored rows as the index preview does ({@code PreviewSampler.fetchBatch}): the key from
 * {@link StreamSql#KEY_TEXT} (the stored UTF-8 bytes decoded, which is exactly the String ingest consumed), the value's
 * stored bytes, header values as the UTF-8 bytes of their stored text (UTF-8 if the original bytes were, else their
 * base64), and the timestamp in milliseconds. Matchers read headers through {@code decodeHeaderValue}, which maps those
 * bytes back to the same text, so routing sees what ingest saw. A null header value is stored as {@code ""}: blank
 * header text is no id and labels nothing, as the null value failed the matcher at ingest, so both fall through alike.
 */
public final class ChunkSource {

    /**
     * One source message.
     *
     * @param recordedAt        the oldest stored {@code recorded_at} of the source rows at the position (general copies,
     *                          or entity copies of an {@code entity_only} source)
     * @param storedMessageType the oldest general copy's {@code message_type}; null without a general row
     * @param storedMetadata    the oldest general copy's metadata as JSON text; null without one or when NULL
     */
    public record SourceMessage(Position pos, KafkaMessage msg, Instant recordedAt, String storedMessageType,
                                String storedMetadata) {}

    /** A chunk's sources (position order) and stored rows. */
    public record ChunkData(List<SourceMessage> sources, StoredRows stored) {}

    private final ReroutePlanner.PlanHandle plan;
    private final Connection conn;
    private final String topic;

    public ChunkSource(ReroutePlanner.PlanHandle plan) {
        this.plan = plan;
        this.conn = plan.connection();
        this.topic = plan.segment().topic();
    }

    /** The chunk's source messages in position order, one per position. */
    public List<SourceMessage> read(ReroutePlanner.Chunk chunk) throws SQLException {
        return load(chunk).sources();
    }

    /** The chunk's source messages and stored rows, read together. */
    public ChunkData load(ReroutePlanner.Chunk chunk) throws SQLException {
        synchronized (conn) {
            Map<Position, List<StoredRows.StoredGeneralRow>> general = new LinkedHashMap<>();
            List<SourceMessage> sources = chunk.size() == 0 ? List.of()
                    : plan.segment().entityOnly() ? entitySources(chunk) : generalSources(chunk, general);
            Map<String, Map<Position, List<StoredRows.StoredEntityRow>>> entity = new LinkedHashMap<>();
            for (Map.Entry<String, String> e : plan.storedTables().entrySet()) {
                entity.put(e.getKey(), storedEntityRows(e.getValue(), chunk));
            }
            StoredRows stored = new StoredRows(plan.segment().entityOnly(), new LinkedHashSet<>(plan.routedTypes()),
                    new LinkedHashSet<>(plan.extraSourceTypes()), entity, general);
            return new ChunkData(sources, stored);
        }
    }

    /** General copies of the chunk's positions, oldest first per position; the oldest is the source. */
    private List<SourceMessage> generalSources(ReroutePlanner.Chunk chunk,
                                               Map<Position, List<StoredRows.StoredGeneralRow>> general)
            throws SQLException {
        String table = "general_" + SchemaManager.normalize(topic);
        if (!ReroutePlanner.lakeTableExists(conn, table)) return List.of();
        String ix = ReroutePlanner.lakeColumnExists(conn, table, SchemaManager.IX_STAMP_COLUMN)
                ? "g." + SchemaManager.IX_STAMP_COLUMN : "CAST(NULL AS VARCHAR)";
        String md = ReroutePlanner.lakeColumnExists(conn, table, "metadata")
                ? "CAST(CAST(g.metadata AS JSON) AS VARCHAR)" : "CAST(NULL AS VARCHAR)";
        String sql = "SELECT " + payloadColumns("g") + ", g.message_type AS stored_message_type, " + md
                + " AS metadata_json, " + ix + " AS ix_stamp FROM lake.main." + table + " g" + joinPositions("g")
                + " ORDER BY r.idx, g.recorded_at";
        List<SourceMessage> out = new ArrayList<>();
        ReroutePlanner.query(conn, sql, chunkParams(chunk), rs -> {
            Position last = null;
            while (rs.next()) {
                Position pos = position(rs);
                general.computeIfAbsent(pos, k -> new ArrayList<>()).add(new StoredRows.StoredGeneralRow(
                        rs.getString("stored_message_type"), rs.getString("metadata_json"), rs.getString("ix_stamp"),
                        Position.ofMicros(rs.getLong("rec_us"))));
                if (pos.equals(last)) continue;
                last = pos;
                out.add(new SourceMessage(pos, message(rs, pos), Position.ofMicros(rs.getLong("first_rec_us")),
                        rs.getString("stored_message_type"), rs.getString("metadata_json")));
            }
            return null;
        });
        return out;
    }

    /** {@code entity_only}: the distinct positions of the routed and source types' rows, the payload of any copy. */
    private List<SourceMessage> entitySources(ReroutePlanner.Chunk chunk) throws SQLException {
        List<String> parts = new ArrayList<>();
        List<Object> params = new ArrayList<>();
        for (String type : plan.storedTables().keySet()) {
            String table = "entity_" + SchemaManager.normalize(type);
            if (!ReroutePlanner.lakeTableExists(conn, table)) continue;
            parts.add("SELECT kafka_timestamp, kafka_partition, kafka_offset, recorded_at, kafka_key, kafka_value, headers"
                    + " FROM lake.main." + table + " WHERE topic = CAST(? AS VARCHAR)");
            params.add(topic);
        }
        if (parts.isEmpty()) return List.of();
        String sql = "SELECT " + payloadColumns("e") + " FROM (" + String.join(" UNION ALL ", parts) + ") e"
                + joinPositions("e") + " ORDER BY r.idx, e.recorded_at";
        params.addAll(chunkParams(chunk));
        List<SourceMessage> out = new ArrayList<>();
        ReroutePlanner.query(conn, sql, params, rs -> {
            Position last = null;
            while (rs.next()) {
                Position pos = position(rs);
                if (pos.equals(last)) continue;
                last = pos;
                out.add(new SourceMessage(pos, message(rs, pos), Position.ofMicros(rs.getLong("first_rec_us")), null, null));
            }
            return null;
        });
        return out;
    }

    private static String payloadColumns(String a) {
        return "epoch_us(" + a + ".kafka_timestamp) AS ts_us, epoch_ms(" + a + ".kafka_timestamp) AS ts_ms, "
                + a + ".kafka_partition, " + a + ".kafka_offset, epoch_us(" + a + ".recorded_at) AS rec_us,"
                + " epoch_us(r.rec) AS first_rec_us, " + StreamSql.KEY_TEXT.replace("kafka_key", a + ".kafka_key")
                + " AS key_text, " + a + ".kafka_value, " + a + ".headers";
    }

    /** Joins {@code rr_positions} on the position, restricted to the chunk's index range and timestamp span. */
    private static String joinPositions(String a) {
        return " JOIN " + ReroutePlanner.POSITIONS + " r ON " + a + ".kafka_partition = r.p AND " + a
                + ".kafka_offset = r.o AND " + a + ".kafka_timestamp = r.ts"
                + " WHERE r.idx >= CAST(? AS BIGINT) AND r.idx < CAST(? AS BIGINT)"
                + " AND " + a + ".kafka_timestamp BETWEEN make_timestamptz(CAST(? AS BIGINT))"
                + " AND make_timestamptz(CAST(? AS BIGINT))";
    }

    private static List<Object> chunkParams(ReroutePlanner.Chunk chunk) {
        return new ArrayList<>(List.of(chunk.startIdx(), chunk.endIdx(), chunk.first().micros(), chunk.last().micros()));
    }

    private static Position position(ResultSet rs) throws SQLException {
        return new Position(rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), Position.ofMicros(rs.getLong("ts_us")));
    }

    private KafkaMessage message(ResultSet rs, Position pos) throws SQLException {
        List<KafkaMessage.Header> headers = new ArrayList<>();
        for (CassetteRecord.Header h : TopicReplayService.mapHeaders(rs.getObject("headers"))) {
            headers.add(new KafkaMessage.Header(h.key(),
                    h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
        }
        return new KafkaMessage(topic, pos.partition(), pos.offset(), rs.getLong("ts_ms"), rs.getString("key_text"),
                rs.getBytes("kafka_value"), List.copyOf(headers));
    }

    /** {@code rr_stored_<type>} rows in the chunk's stored range. */
    private Map<Position, List<StoredRows.StoredEntityRow>> storedEntityRows(String table, ReroutePlanner.Chunk chunk)
            throws SQLException {
        List<Object> params = new ArrayList<>();
        StringBuilder where = new StringBuilder("TRUE");
        if (chunk.storedAfter() != null) where.append(" AND ").append(ReroutePlanner.after(chunk.storedAfter(), params));
        if (chunk.storedThrough() != null) {
            where.append(" AND NOT ").append(ReroutePlanner.after(chunk.storedThrough(), params));
        }
        String sql = "SELECT epoch_us(kafka_timestamp) AS ts_us, kafka_partition, kafka_offset, entity_id, bucket,"
                + " epoch_us(recorded_at) AS rec_us, message_type, metadata_json FROM " + table + " WHERE " + where
                + " ORDER BY kafka_timestamp, kafka_partition, kafka_offset, recorded_at";
        return ReroutePlanner.query(conn, sql, params, rs -> {
            Map<Position, List<StoredRows.StoredEntityRow>> out = new HashMap<>();
            while (rs.next()) {
                out.computeIfAbsent(position(rs), k -> new ArrayList<>()).add(new StoredRows.StoredEntityRow(
                        rs.getString("entity_id"), rs.getInt("bucket"), Position.ofMicros(rs.getLong("rec_us")),
                        rs.getString("message_type"), rs.getString("metadata_json")));
            }
            return out;
        });
    }
}
