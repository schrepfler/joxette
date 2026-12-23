package com.joxette.streams;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.index.StampRegistry;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.KafkaKeyText;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.Order;
import com.joxette.replay.TopicReplayService;
import com.joxette.replay.transform.TransformPipeline;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import com.joxette.sol.EntityRecordAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/**
 * The one place a SOL stream's entity sequence is loaded, so the preview and the replay
 * cannot disagree about which events a query sees.
 *
 * <p>Batched loads ({@link #loadPage}, {@link #loadEntities}, {@link #countEntities}: the preview's) run on the
 * {@code solQueryExecutor}, a stream replay's {@link #load} on the {@code solReplayQueryExecutor} (both per-query
 * duplicates of the streams connection, never the shared connection), so previews can't hold up a running replay: one
 * statement picks a page of entity ids, one more loads all their rows. They return, entity by entity, what {@link EntityReplayService}'s ASC per-entity
 * query with dedup {@code OFFSET} returns.
 */
@Component
public class StreamSequenceLoader {

    /**
     * Window and message-type filter of one load: the window {@code [from, to]} is inclusive at both ends.
     *
     * @param sample {@code null}: pages go by {@code entity_id}. Else they go by the MD5 of the sample number and the
     *               id, so each number gives another, repeatable order; other loads ignore it
     */
    public record LoadOptions(Instant from, Instant to, List<String> messageTypes, Integer sample) {

        public LoadOptions(Instant from, Instant to, List<String> messageTypes) {
            this(from, to, messageTypes, null);
        }

        /** Entity ids in the order pages go by. */
        public Comparator<String> pageOrder() {
            if (sample == null) return LoadOptions::compareIds;
            return Comparator.comparing(this::rank).thenComparing(LoadOptions::compareIds);
        }

        /** What a sample orders {@code entityId} by; the same as {@link #SAMPLE_RANK} in SQL. */
        String rank(String entityId) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("MD5")
                        .digest((sample + ":" + entityId).getBytes(StandardCharsets.UTF_8)));
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("MD5 unavailable", e);
            }
        }

        /** As the catalog does: VARCHAR compares by UTF-8 bytes, i.e. by code point. */
        private static int compareIds(String a, String b) {
            return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
        }

        public static LoadOptions of(StreamDefinition.SourceOptions s, Instant fromOverride, Instant toOverride) {
            if (s != null) {
                if (s.lastN() != null) {
                    throw new ValidationException("lastN is not supported for SOL streams");
                }
                if (s.dedup() != null && s.dedup() != DedupPolicy.OFFSET) {
                    throw new ValidationException("dedup '" + s.dedup().getValue()
                            + "' is not supported for SOL streams (only offset)");
                }
            }
            Instant from = fromOverride != null ? fromOverride : (s == null ? null : s.from());
            Instant to = toOverride != null ? toOverride : (s == null ? null : s.to());
            List<String> types = s == null ? null : s.messageTypes();
            return new LoadOptions(from, to, types == null || types.isEmpty() ? null : types);
        }
    }

    /**
     * One entity's events in ascending order; {@code ixDims} is parallel to {@code records} (the {@code ix_} dims of
     * each record, empty when the plan names none).
     */
    public record LoadedSequence(String entityId, List<EntityRecord> records, List<Map<String, Object>> ixDims) {}

    /** Whole entities in {@link LoadOptions#pageOrder}; {@code lastEntityId} is the keyset for the next page. */
    public record SequencePage(List<LoadedSequence> sequences, String lastEntityId, boolean hasMore) {}

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int DEFAULT_BUCKETS = 256;
    /** What a sample orders entities by (bind: the sample number and a colon); hex, so it compares as Java does. */
    private static final String SAMPLE_RANK = "md5(? || entity_id)";
    /** The payload as JSON, NULL when it is not UTF-8 or not JSON. */
    private static final String PAYLOAD_JSON = "TRY(decode(kafka_value)::JSON)";
    private static final String IS_OBJECT = "coalesce(json_type(" + PAYLOAD_JSON + ") = 'OBJECT', false)";
    /** The type's configured bucket count (bind: the entity type), defaulting as {@code EntityReplayService} does. */
    private static final String BUCKET_COUNT =
            "coalesce((SELECT bucket_count FROM entity_type_configs WHERE entity_type = ?), " + DEFAULT_BUCKETS + ")";
    /** Dedup OFFSET: one row per (entity, topic, partition, offset), the latest recorded copy. */
    private static final String QUALIFY_LATEST_COPY =
            " QUALIFY row_number() OVER (PARTITION BY entity_id, topic, kafka_partition::BIGINT, kafka_offset"
                    + " ORDER BY recorded_at DESC) = 1";
    /** A stream replay loads one whole entity in one statement; it gets longer than a preview's statements. */
    public static final Duration REPLAY_LOAD_BUDGET = Duration.ofMinutes(5);
    private static final Logger log = LoggerFactory.getLogger(StreamSequenceLoader.class);

    /** How the loader runs its statements; a seam for tests. {@code budget} null = the executor's own timeout. */
    interface Statements {
        <T> T run(SqlQuery q, StreamQueryExecutor.RowMapper<T> mapper, Duration budget);
    }

    private final EntityReplayService entities;
    /** The preview's loads. */
    private final Statements statements;
    /** A stream replay's loads ({@link #load}). */
    private final Statements replayStatements;
    private final LongConsumer backoff;
    /** The metadata index's stamps; null = {@code ix_} dims always come from the extractor. */
    private final StampRegistry stamps;
    private final JoxetteProperties.Index index;
    /** Last bucket count seen per entity type: the rows statement prunes with it and checks it. */
    private final Map<String, Integer> bucketCounts = new ConcurrentHashMap<>();

    /** Per-entity loads only, through {@link EntityReplayService} (tests); the batched loads need an executor. */
    public StreamSequenceLoader(EntityReplayService entities) {
        this(entities, (Statements) null, TopicReplayService::sleepBackoff);
    }

    /** Without the index: {@code ix_} dims always come from the extractor (tests). */
    public StreamSequenceLoader(EntityReplayService entities, StreamQueryExecutor sol) {
        this(entities, sol == null ? null : on(sol), TopicReplayService::sleepBackoff);
    }

    /** One executor for preview and replay loads (tests). */
    public StreamSequenceLoader(EntityReplayService entities, StreamQueryExecutor sol, StampRegistry stamps,
                                JoxetteProperties properties) {
        this(entities, sol, sol, stamps, properties);
    }

    @Autowired
    public StreamSequenceLoader(EntityReplayService entities, @Qualifier("solQueryExecutor") StreamQueryExecutor sol,
                                @Qualifier("solReplayQueryExecutor") StreamQueryExecutor solReplay,
                                StampRegistry stamps, JoxetteProperties properties) {
        this(entities, sol == null ? null : on(sol), solReplay == null ? null : on(solReplay),
                TopicReplayService::sleepBackoff, stamps, properties.getIndex());
    }

    StreamSequenceLoader(EntityReplayService entities, Statements statements, LongConsumer backoff) {
        this(entities, statements, statements, backoff, null, null);
    }

    StreamSequenceLoader(EntityReplayService entities, Statements statements, LongConsumer backoff, StampRegistry stamps,
                         JoxetteProperties.Index index) {
        this(entities, statements, statements, backoff, stamps, index);
    }

    StreamSequenceLoader(EntityReplayService entities, Statements statements, Statements replayStatements,
                         LongConsumer backoff, StampRegistry stamps, JoxetteProperties.Index index) {
        this.entities = entities;
        this.statements = statements;
        this.replayStatements = replayStatements;
        this.backoff = backoff;
        this.stamps = stamps;
        this.index = index;
    }

    private static Statements on(StreamQueryExecutor sol) {
        return new Statements() {
            @Override
            public <T> T run(SqlQuery q, StreamQueryExecutor.RowMapper<T> mapper, Duration budget) {
                return budget == null ? sol.query(q, mapper) : sol.query(q, mapper, Deadline.in(budget), new CancelToken());
            }
        };
    }

    /**
     * Loads one entity's events in ascending order with the identity pipeline (the stream replay's load): one statement
     * with a {@link #REPLAY_LOAD_BUDGET} deadline, retried on transient object-store errors.
     */
    public List<EntityRecord> load(String entityType, String entityId, LoadOptions o) throws SQLException {
        return load(entityType, entityId, o, SolFieldPlan.FULL).records();
    }

    /**
     * As {@link #load(String, String, LoadOptions)}, with the {@code ix_} dims {@code plan} names: the stream replay's
     * load (replay budget and retry, but the same rows and dims as the preview's). No events = no records.
     */
    public LoadedSequence load(String entityType, String entityId, LoadOptions o, SolFieldPlan plan)
            throws SQLException {
        if (replayStatements != null) {
            List<LoadedSequence> loaded = loadEntities(replayStatements, entityType, List.of(entityId), o, plan,
                    REPLAY_LOAD_BUDGET);
            return loaded.isEmpty() ? new LoadedSequence(entityId, List.of(), List.of()) : loaded.getFirst();
        }
        List<EntityRecord> out = new ArrayList<>();
        entities.streamEntityEvents(entityType, entityId, o.from(), o.to(), out::add,
                TransformPipeline.IDENTITY, "", Order.ASC, null, null, o.messageTypes());
        return new LoadedSequence(entityId, out, Collections.nCopies(out.size(), Map.of()));
    }

    /**
     * The entities after {@code afterEntityId} ({@code null} = from the first) with at least one event in the window
     * and types, at most {@code pageSize} of them, each with all its events. A missing table gives an empty page.
     */
    public SequencePage loadPage(String entityType, LoadOptions o, SolFieldPlan plan, String afterEntityId, int pageSize) {
        String table = table(entityType);
        List<Object> binds = new ArrayList<>();
        binds.add(entityType);
        boolean sampled = o.sample() != null;
        StringBuilder inner = new StringBuilder("SELECT DISTINCT entity_id FROM ").append(table).append(" WHERE 1=1");
        appendWindow(inner, binds, o);
        if (afterEntityId != null && !sampled) {
            inner.append(" AND entity_id > ?");
            binds.add(afterEntityId);
        }
        String order = "entity_id";
        if (sampled) {
            // ranked once per entity, not per row
            inner.insert(0, "SELECT entity_id, " + SAMPLE_RANK + " AS sample_rank FROM (").append(')');
            binds.add(1, o.sample() + ":");
            if (afterEntityId != null) {
                inner.append(" WHERE (sample_rank, entity_id) > (?, ?)");
                binds.add(o.rank(afterEntityId));
                binds.add(afterEntityId);
            }
            order = "sample_rank, entity_id";
        }
        inner.append(" ORDER BY ").append(order).append(" LIMIT ").append(Math.max(pageSize, 0) + 1);
        // The bucket count rides along, so a page stays two statements.
        String sql = "SELECT entity_id, " + BUCKET_COUNT + " AS bucket_count FROM (" + inner + ") ORDER BY " + order;
        record Ids(List<String> ids, int buckets) {}
        Ids found;
        try {
            found = statements.run(new SqlQuery(sql, binds), rs -> {
                List<String> ids = new ArrayList<>();
                int buckets = DEFAULT_BUCKETS;
                while (rs.next()) {
                    ids.add(rs.getString(1));
                    buckets = rs.getInt(2);
                }
                return new Ids(ids, buckets);
            }, null);
        } catch (UpstreamUnavailableException e) {
            if (isMissingTable(e)) return new SequencePage(List.of(), null, false);
            throw e;
        }
        boolean hasMore = found.ids().size() > pageSize;
        List<String> ids = hasMore ? found.ids().subList(0, pageSize) : found.ids();
        if (ids.isEmpty()) return new SequencePage(List.of(), null, false);
        bucketCounts.put(entityType, found.buckets());
        List<LoadedSequence> sequences = rows(statements, entityType, ids, found.buckets(), false, o, plan, null).sequences();
        if (sampled) sequences = sequences.stream().sorted(Comparator.comparing(LoadedSequence::entityId, o.pageOrder())).toList();
        return new SequencePage(sequences, ids.getLast(), hasMore);
    }

    /**
     * The given entities' events, in {@code entityIds} order; entities without events in the window are omitted.
     * Retried on transient object-store errors; each statement has the executor's own timeout.
     */
    public List<LoadedSequence> loadEntities(String entityType, List<String> entityIds, LoadOptions o, SolFieldPlan plan) {
        return loadEntities(statements, entityType, entityIds, o, plan, null);
    }

    private List<LoadedSequence> loadEntities(Statements on, String entityType, List<String> entityIds, LoadOptions o,
                                              SolFieldPlan plan, Duration budget) {
        table(entityType);
        if (entityIds.isEmpty()) return List.of();
        List<String> ids = List.copyOf(new LinkedHashSet<>(entityIds));
        List<LoadedSequence> loaded = withObjectStoreRetry("sequence load:" + entityType, () -> {
            try {
                return rowsLearningBuckets(on, entityType, ids, o, plan, budget);
            } catch (UpstreamUnavailableException e) {
                if (isMissingTable(e)) return List.of();
                throw e;
            }
        });
        Map<String, LoadedSequence> byId = new LinkedHashMap<>();
        loaded.forEach(s -> byId.put(s.entityId(), s));
        List<LoadedSequence> out = new ArrayList<>();
        for (String id : ids) {
            LoadedSequence s = byId.get(id);
            if (s != null) out.add(s);
        }
        return out;
    }

    /**
     * One statement in the usual case: the rows query prunes to the buckets of the last bucket count seen for the type
     * and also returns the configured count; only when that differs (first load of a type with a non-default count, or a
     * changed count) does it run again with the configured one.
     */
    private List<LoadedSequence> rowsLearningBuckets(Statements on, String entityType, List<String> ids, LoadOptions o,
                                                     SolFieldPlan plan, Duration budget) {
        int guess = bucketCounts.getOrDefault(entityType, DEFAULT_BUCKETS);
        Rows rows = rows(on, entityType, ids, guess, true, o, plan, budget);
        if (rows.configuredBuckets() != guess) {
            bucketCounts.put(entityType, rows.configuredBuckets());
            rows = rows(on, entityType, ids, rows.configuredBuckets(), true, o, plan, budget);
        }
        return rows.sequences();
    }

    /**
     * Runs {@code load} again on a transient object-store error, as {@code TopicReplayService.withObjectStoreRetry}
     * does (same predicate, attempts and backoff), without its shared-connection healing: SOL loads never use it.
     */
    private <T> T withObjectStoreRetry(String description, Supplier<T> load) {
        for (int attempt = 1; ; attempt++) {
            try {
                return load.get();
            } catch (RuntimeException e) {
                if (!TopicReplayService.isTransientObjectStoreError(e)
                        || attempt >= TopicReplayService.OBJECT_STORE_RETRY_ATTEMPTS) {
                    throw e;
                }
                log.warn("{}: transient object-store error on attempt {}/{}, retrying: {}", description, attempt,
                        TopicReplayService.OBJECT_STORE_RETRY_ATTEMPTS, rootMessage(e));
                backoff.accept(TopicReplayService.computeBackoffMs(
                        TopicReplayService.OBJECT_STORE_RETRY_BASE_DELAY_MS, attempt));
            }
        }
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) t = t.getCause();
        return String.valueOf(t.getMessage());
    }

    /** Distinct entities with at least one event in the window and types; 0 when the table is missing. */
    public long countEntities(String entityType, LoadOptions o) {
        List<Object> binds = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT COUNT(DISTINCT entity_id) FROM ").append(table(entityType))
                .append(" WHERE 1=1");
        appendWindow(sql, binds, o);
        try {
            return statements.run(new SqlQuery(sql.toString(), binds), rs -> rs.next() ? rs.getLong(1) : 0L, null);
        } catch (UpstreamUnavailableException e) {
            if (isMissingTable(e)) return 0;
            throw e;
        }
    }

    // -------------------------------------------------------------------------
    // Rows
    // -------------------------------------------------------------------------

    /** The rows of one load and, when asked for, the type's configured bucket count. */
    private record Rows(int configuredBuckets, List<LoadedSequence> sequences) {}

    /**
     * A loaded row and its {@code ix_} dims; {@code needsRaw} when a picked value is JSON that DuckDB reads but the
     * payload mapper rejects.
     */
    private record Row(EntityRecord record, boolean needsRaw, Map<String, Object> ixDims) {}

    /**
     * All events of {@code ids} in one statement, grouped by entity in {@code entity_id} order. Matches the per-entity
     * replay query: window and types in WHERE, then dedup on (topic, partition, offset) keeping the latest recorded
     * copy, ordered by (kafka_timestamp, recorded_at, topic, partition, offset). Prunes to the buckets of {@code ids}
     * under {@code bucketCount}; with {@code withConfig} the statement also returns the configured count (one row with
     * NULL columns when nothing matches).
     */
    private Rows rows(Statements on, String entityType, List<String> ids, int bucketCount, boolean withConfig,
                      LoadOptions o, SolFieldPlan plan, Duration budget) {
        List<Object> binds = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT entity_id, message_type, topic, kafka_partition, kafka_offset, ")
                .append("kafka_timestamp, recorded_at, ").append(KafkaKeyText.SQL).append(" AS kafka_key, headers, ");
        boolean narrow = !plan.fullPayload();
        if (narrow) {
            // Objects come back as the picked keys (SQL NULL = key missing); anything else keeps its raw bytes.
            sql.append(IS_OBJECT).append(" AS v_obj, CASE WHEN ").append(IS_OBJECT)
                    .append(" THEN NULL ELSE kafka_value END AS kafka_value");
            if (!plan.payloadKeys().isEmpty()) {
                sql.append(", json_extract(").append(PAYLOAD_JSON).append(", [")
                        .append(String.join(", ", Collections.nCopies(plan.payloadKeys().size(), "?")))
                        .append("])::VARCHAR[] AS v_picks");
                for (String k : plan.payloadKeys()) binds.add(jsonPath(k));
            }
        } else {
            sql.append("kafka_value");
        }
        IndexFieldColumns ix = IndexFieldColumns.of(plan, "entity_" + entityType, indexSnapshot());
        ix.appendColumns(sql, binds);
        sql.append(" FROM ").append(table(entityType));
        appendEntityFilter(sql, binds, entityType, ids, bucketCount, o);
        sql.append(QUALIFY_LATEST_COPY);
        String order = " ORDER BY entity_id, kafka_timestamp, recorded_at, topic, kafka_partition, kafka_offset";
        String statement;
        if (withConfig) {
            binds.addFirst(entityType);
            statement = "SELECT cfg.bucket_count AS cfg_buckets, r.* FROM (SELECT " + BUCKET_COUNT
                    + " AS bucket_count) cfg LEFT JOIN (" + sql + ") r ON true" + order;
        } else {
            statement = sql + order;
        }
        boolean picks = narrow && !plan.payloadKeys().isEmpty();
        record Fetched(int configured, List<Row> rows) {}
        Fetched fetched = on.run(new SqlQuery(statement, binds), rs -> {
            int configured = bucketCount;
            List<Row> out = new ArrayList<>();
            while (rs.next()) {
                if (withConfig) configured = rs.getInt("cfg_buckets");
                if (rs.getString("entity_id") == null) continue;   // the config row of an empty result
                if (!narrow) {
                    byte[] raw = rs.getBytes("kafka_value");
                    EntityRecord r = record(rs, encode(raw));
                    out.add(new Row(r, false, ixDims(ix, rs, r, raw)));
                } else {
                    String value = value(rs, plan.payloadKeys(), picks);
                    boolean needsRaw = value == null && rs.getBoolean("v_obj");
                    EntityRecord r = record(rs, needsRaw ? null : value);
                    out.add(new Row(r, needsRaw, ixDims(ix, rs, r, null)));
                }
            }
            return new Fetched(configured, out);
        }, budget);
        List<EntityRecord> records = withRawValues(on, entityType, ids, bucketCount, o, fetched.rows(), budget);
        Map<String, LoadedSequence> byEntity = new LinkedHashMap<>();
        for (int i = 0; i < records.size(); i++) {
            EntityRecord r = records.get(i);
            LoadedSequence s = byEntity.computeIfAbsent(r.entityId(),
                    k -> new LoadedSequence(k, new ArrayList<>(), new ArrayList<>()));
            s.records().add(r);
            s.ixDims().add(fetched.rows().get(i).ixDims());
        }
        List<LoadedSequence> out = new ArrayList<>(byEntity.size());
        byEntity.values().forEach(s -> out.add(new LoadedSequence(s.entityId(), List.copyOf(s.records()),
                Collections.unmodifiableList(s.ixDims()))));
        return new Rows(fetched.configured(), out);
    }

    /**
     * Fills in the raw value of the rows whose narrowed picks the payload mapper can't read (DuckDB accepts a few
     * spellings Jackson doesn't, such as {@code nan}): the full load would see the raw value there too. Rare, so
     * one more statement only when there are such rows.
     */
    private List<EntityRecord> withRawValues(Statements on, String entityType, List<String> ids, int bucketCount,
                                             LoadOptions o, List<Row> rows, Duration budget) {
        List<Row> missing = rows.stream().filter(Row::needsRaw).toList();
        if (missing.isEmpty()) return rows.stream().map(Row::record).toList();
        List<Object> binds = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT entity_id, topic, kafka_partition, kafka_offset, kafka_value FROM ")
                .append(table(entityType));
        appendEntityFilter(sql, binds, entityType, ids, bucketCount, o);
        sql.append(" AND (");
        for (int i = 0; i < missing.size(); i++) {
            EntityRecord r = missing.get(i).record();
            sql.append(i == 0 ? "" : " OR ").append("(entity_id = ? AND topic = ? AND kafka_partition = ? AND kafka_offset = ?)");
            binds.addAll(List.of(r.entityId(), r.topic(), r.partition(), r.offset()));
        }
        sql.append(')').append(QUALIFY_LATEST_COPY);
        Map<String, String> raw = on.run(new SqlQuery(sql.toString(), binds), rs -> {
            Map<String, String> out = new HashMap<>();
            while (rs.next()) {
                out.put(position(rs.getString(1), rs.getString(2), rs.getInt(3), rs.getLong(4)),
                        encode(rs.getBytes(5)));
            }
            return out;
        }, budget);
        List<EntityRecord> out = new ArrayList<>(rows.size());
        for (Row row : rows) {
            EntityRecord r = row.record();
            out.add(!row.needsRaw() ? r : new EntityRecord(r.entityId(), r.messageType(), r.topic(), r.partition(),
                    r.offset(), r.timestamp(), r.recordedAt(), r.key(),
                    raw.get(position(r.entityId(), r.topic(), r.partition(), r.offset())), r.headers()));
        }
        return out;
    }

    private static String position(String entityId, String topic, int partition, long offset) {
        return entityId + '\u0000' + topic + '\u0000' + partition + '\u0000' + offset;
    }

    /** {@code WHERE} the entities of {@code ids}, pruned to their buckets, in the window and types. */
    private static void appendEntityFilter(StringBuilder sql, List<Object> binds, String entityType, List<String> ids,
                                           int bucketCount, LoadOptions o) {
        sql.append(" WHERE entity_id IN (").append(String.join(", ", Collections.nCopies(ids.size(), "?"))).append(')');
        binds.addAll(ids);
        TreeSet<Integer> buckets = new TreeSet<>();
        for (String id : ids) buckets.add(MessageRouter.computeBucket(entityType, id, bucketCount));
        sql.append(" AND bucket IN (").append(String.join(", ", buckets.stream().map(String::valueOf).toList())).append(')');
        appendWindow(sql, binds, o);
    }

    /** A row's {@code ix_} dims; {@code raw} is its whole value when the projection loaded it (full plan). */
    private static Map<String, Object> ixDims(IndexFieldColumns ix, ResultSet rs, EntityRecord r, byte[] raw)
            throws SQLException {
        return ix.any() ? ix.dims(rs, r, raw) : Map.of();
    }

    /**
     * The registry snapshot {@code ix_} dims may read the index under, or null (every row through the extractor):
     * reads need both {@code joxette.index.enabled} and {@code joxette.index.read-enabled}, as the timeline's do.
     */
    private StampRegistry.Snapshot indexSnapshot() {
        if (stamps == null || index == null || !index.isEnabled() || !index.isReadEnabled()) return null;
        return stamps.current();
    }

    /** As the per-entity replay returns it (through {@code ReplayMessage}): no headers is {@code null}, not empty. */
    private static EntityRecord record(ResultSet rs, String value) throws SQLException {
        List<CassetteRecord.Header> headers = TopicReplayService.mapHeaders(rs.getObject("headers"));
        return new EntityRecord(
                rs.getString("entity_id"),
                rs.getString("message_type"),
                rs.getString("topic"),
                rs.getInt("kafka_partition"),
                rs.getLong("kafka_offset"),
                rs.getObject("kafka_timestamp", OffsetDateTime.class).toInstant(),
                rs.getObject("recorded_at", OffsetDateTime.class).toInstant(),
                rs.getString("kafka_key"),
                value,
                headers.isEmpty() ? null : headers);
    }

    /**
     * The narrowed payload: a JSON object of the picked keys present, or the raw value when it is no JSON object;
     * {@code null} for an object when a picked value is one the payload mapper can't read.
     */
    private static String value(ResultSet rs, List<String> keys, boolean hasPicks) throws SQLException {
        if (!rs.getBoolean("v_obj")) return encode(rs.getBytes("kafka_value"));
        StringBuilder obj = new StringBuilder("{");
        if (hasPicks) {
            Array arr = rs.getArray("v_picks");
            Object[] picked = (Object[]) arr.getArray();
            for (int i = 0; i < keys.size(); i++) {
                Object v = picked[i];
                if (v == null) continue;
                if (!readable(v.toString())) return null;
                if (obj.length() > 1) obj.append(',');
                obj.append(JSON.writeValueAsString(keys.get(i))).append(':').append(v);
            }
        }
        return encode(obj.append('}').toString().getBytes(StandardCharsets.UTF_8));
    }

    /** Whether the payload mapper (the adapter's, as lenient as it is) reads {@code json}. */
    private static boolean readable(String json) {
        try {
            EntityRecordAdapter.payloadMapper().readTree(json);
            return true;
        } catch (JacksonException e) {
            return false;
        }
    }

    private static String encode(byte[] bytes) {
        return bytes == null ? null : Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** {@code $."key"}, with {@code "} and {@code \} escaped. */
    private static String jsonPath(String key) {
        return "$.\"" + key.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    /** {@code messageTypes} null/empty = all; the window {@code [from, to]} on {@code kafka_timestamp}, inclusive. */
    private static void appendWindow(StringBuilder sql, List<Object> binds, LoadOptions o) {
        List<String> types = o.messageTypes();
        if (types != null && !types.isEmpty()) {
            sql.append(" AND message_type IN (")
                    .append(String.join(", ", Collections.nCopies(types.size(), "?"))).append(')');
            binds.addAll(types);
        }
        if (o.from() != null) {
            sql.append(" AND kafka_timestamp >= ?");
            binds.add(OffsetDateTime.ofInstant(o.from(), ZoneOffset.UTC));
        }
        if (o.to() != null) {
            sql.append(" AND kafka_timestamp <= ?");
            binds.add(OffsetDateTime.ofInstant(o.to(), ZoneOffset.UTC));
        }
    }

    /** The type's table; a name that isn't one is a 400. */
    public static String table(String entityType) {
        if (entityType == null || !entityType.matches("[a-z][a-z0-9_]*")) {
            throw ValidationException.field("entityType", "must match [a-z][a-z0-9_]* (got '%s')".formatted(entityType));
        }
        return "lake.main.entity_" + entityType;
    }

    /** Whether a statement failed because its table doesn't exist (nothing recorded yet). */
    public static boolean isMissingTable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String m = String.valueOf(t.getMessage());
            if (m.contains("does not exist") && m.contains("Table")) return true;
        }
        return false;
    }
}
