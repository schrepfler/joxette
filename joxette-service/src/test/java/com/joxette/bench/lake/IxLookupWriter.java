package com.joxette.bench.lake;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.MessageIndexer;
import com.joxette.index.ParsedValue;
import com.joxette.index.TopicIndexPlan;
import com.joxette.recording.BenchWriterAccess;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * L3's write path (spec 6.1): {@code lake.main.ix_lookup}, an ordinary DuckLake table next to the L0 cassette tables.
 * Each general batch adds one row per (member, value, epoch_day, kafka_partition) it holds, with the batch's min/max
 * offset and row count for that key; the rows go in the general INSERT's transaction (on the writer's own connection,
 * through {@link #aroundInsert()}), so the lake has exactly L0's snapshots.
 *
 * <p>The table is append-only: a key seen in several batches has several rows, and a reader aggregates them
 * ({@code min(min_offset)}, {@code max(max_offset)}, {@code sum(row_count)} per day and partition). An upsert would read
 * the whole lookup back from the store for every batch and leave delete files behind; the per-batch rows are what a
 * production writer would append. Members are the timeline filter keys of the plan: {@code entity:<type>} per entity
 * type, {@code json:<expression>} per indexed field. Values are text: the entity id, or the field value as the metadata's
 * JSON writes it (a long as its decimal digits).
 *
 * <p>A row whose value for a member is unknown (the field is in {@code skipped}, or the row has no metadata at all) adds
 * the member's key with {@code value} NULL, so a reader that also takes the NULL-value ranges never drops a row the decoding
 * path would match. A member that is simply absent from a row adds nothing (the decoding path can't match it either).
 * {@code epoch_day} is {@code epoch_day(recorded_at)} (UTC days since 1970), the general table's partition.
 *
 * <p>Since L3's rows are written with metadata NULL (L0), {@link #index} computes each row's metadata with the
 * production {@link MessageIndexer} and the router's plan, exactly as L1's router does.
 */
public final class IxLookupWriter {

    public static final String TABLE = "ix_lookup";
    /** Rows per INSERT statement (8 bound parameters each). */
    private static final int ROWS_PER_STATEMENT = 1_000;

    private final Function<ConsumerRecord<String, byte[]>, Instant> recordedAt;
    private final MessageIndexer indexer = new MessageIndexer(new EntityIdExtractor());
    private Staged staged;

    private record Staged(String topic, List<ConsumerRecord<String, byte[]>> batch, List<IndexedMetadata> md,
                          TopicIndexPlan plan) {}

    /** {@code recordedAt}: the general writer's per-row recorded_at (the lookup's epoch_day follows it). */
    public IxLookupWriter(Function<ConsumerRecord<String, byte[]>, Instant> recordedAt) {
        this.recordedAt = recordedAt;
    }

    public static String ddl() {
        return """
                CREATE TABLE IF NOT EXISTS lake.main.ix_lookup (
                    topic           VARCHAR NOT NULL,
                    member          VARCHAR NOT NULL,
                    value           VARCHAR,
                    epoch_day       INTEGER NOT NULL,
                    kafka_partition INTEGER NOT NULL,
                    min_offset      BIGINT  NOT NULL,
                    max_offset      BIGINT  NOT NULL,
                    row_count       BIGINT  NOT NULL
                )
                SORTED BY (member, value, epoch_day)
                """;
    }

    /** The plan's members in plan order: {@code entity:<type>} per entity type, then {@code json:<expression>} per field. */
    public static List<String> members(TopicIndexPlan plan) {
        List<String> out = new ArrayList<>();
        for (String type : plan.entityTypes()) out.add("entity:" + type);
        for (IndexedFieldConfig f : plan.fields()) out.add("json:" + f.expression());
        return out;
    }

    /** Each message's metadata under {@code plan}, as the production router builds it (null: index build failed). */
    public List<IndexedMetadata> index(List<KafkaMessage> messages, TopicIndexPlan plan) {
        List<IndexedMetadata> out = new ArrayList<>(messages.size());
        for (KafkaMessage m : messages) {
            out.add(indexer.evaluate(m, new ParsedValue(m.value()), plan, JoxetteProperties.Index.ConflictCheck.OFF, 1,
                    true, null).metadata());
        }
        return out;
    }

    /** The lookup rows for the next general INSERT (run through {@link #aroundInsert()}); replaces any staged batch. */
    public void stage(String topic, List<ConsumerRecord<String, byte[]>> batch, List<IndexedMetadata> md,
                      TopicIndexPlan plan) {
        if (batch.size() != md.size()) throw new IllegalArgumentException(batch.size() + " records, " + md.size() + " metadata");
        staged = new Staged(topic, List.copyOf(batch), new ArrayList<>(md), plan);
    }

    /**
     * Runs the general INSERT and then the staged lookup rows in one transaction on the writer's connection; on any
     * failure both are rolled back (the staged rows stay staged for the writer's retry).
     */
    public BenchWriterAccess.AroundInsert aroundInsert() {
        return (conn, insert) -> {
            Staged s = Objects.requireNonNull(staged, "no lookup rows staged for this INSERT");
            conn.setAutoCommit(false);
            try {
                insert.execute();
                write(conn, s.topic(), s.batch(), s.md(), s.plan());
                conn.commit();
                staged = null;
            } catch (SQLException | RuntimeException e) {
                try {
                    conn.rollback();
                } catch (SQLException r) {
                    e.addSuppressed(r);
                }
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        };
    }

    /** Inserts {@code batch}'s lookup rows on {@code conn} (in the caller's transaction, if any). */
    public void write(Connection conn, String topic, List<ConsumerRecord<String, byte[]>> batch, List<IndexedMetadata> md,
                      TopicIndexPlan plan) throws SQLException {
        Map<Key, long[]> rows = aggregate(batch, md, plan);   // (min, max, count)
        List<Map.Entry<Key, long[]>> entries = new ArrayList<>(rows.entrySet());
        for (int from = 0; from < entries.size(); from += ROWS_PER_STATEMENT) {
            List<Map.Entry<Key, long[]>> chunk = entries.subList(from, Math.min(entries.size(), from + ROWS_PER_STATEMENT));
            StringBuilder sql = new StringBuilder("INSERT INTO lake.main." + TABLE
                    + " (topic, member, value, epoch_day, kafka_partition, min_offset, max_offset, row_count) VALUES ");
            for (int i = 0; i < chunk.size(); i++) sql.append(i == 0 ? "" : ",").append("(?, ?, ?, ?, ?, ?, ?, ?)");
            try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
                int idx = 1;
                for (Map.Entry<Key, long[]> e : chunk) {
                    Key k = e.getKey();
                    ps.setString(idx++, topic);
                    ps.setString(idx++, k.member());
                    if (k.value() == null) ps.setNull(idx++, Types.VARCHAR);
                    else ps.setString(idx++, k.value());
                    ps.setInt(idx++, k.epochDay());
                    ps.setInt(idx++, k.partition());
                    ps.setLong(idx++, e.getValue()[0]);
                    ps.setLong(idx++, e.getValue()[1]);
                    ps.setLong(idx++, e.getValue()[2]);
                }
                ps.executeUpdate();
            }
        }
    }

    record Key(String member, String value, int epochDay, int partition) {}

    /** One entry per (member, value, epoch_day, partition) of the batch, in first-seen order. */
    Map<Key, long[]> aggregate(List<ConsumerRecord<String, byte[]>> batch, List<IndexedMetadata> md, TopicIndexPlan plan) {
        List<String> types = plan.entityTypes();
        List<IndexedFieldConfig> fields = plan.fields();
        Map<Key, long[]> rows = new LinkedHashMap<>();
        for (int i = 0; i < batch.size(); i++) {
            ConsumerRecord<String, byte[]> r = batch.get(i);
            IndexedMetadata m = md.get(i);
            int day = Math.toIntExact(Math.floorDiv(recordedAt.apply(r).toEpochMilli(), 86_400_000L));
            for (String type : types) {
                if (m == null) add(rows, new Key("entity:" + type, null, day, r.partition()), r.offset());
                else if (m.entities().get(type) != null) {
                    add(rows, new Key("entity:" + type, m.entities().get(type), day, r.partition()), r.offset());
                }
            }
            Map<String, Object> values = m == null ? Map.of() : m.jsonFields();
            for (IndexedFieldConfig f : fields) {
                String member = "json:" + f.expression();
                if (m == null || m.issues().containsKey(f.name())) {
                    add(rows, new Key(member, null, day, r.partition()), r.offset());
                } else if (values.get(f.name()) != null) {
                    add(rows, new Key(member, String.valueOf(values.get(f.name())), day, r.partition()), r.offset());
                }
            }
        }
        return rows;
    }

    private static void add(Map<Key, long[]> rows, Key key, long offset) {
        long[] agg = rows.computeIfAbsent(key, k -> new long[] {offset, offset, 0});
        agg[0] = Math.min(agg[0], offset);
        agg[1] = Math.max(agg[1], offset);
        agg[2]++;
    }
}
