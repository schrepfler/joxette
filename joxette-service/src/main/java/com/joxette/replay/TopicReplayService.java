package com.joxette.replay;

import org.jooq.Condition;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record;
import org.jooq.Record2;
import org.jooq.Result;
import org.jooq.ResultQuery;
import org.jooq.Table;
import org.jooq.exception.DataAccessException;
import org.jooq.impl.DSL;
import org.jooq.impl.SQLDataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import org.duckdb.DuckDBStruct;

import java.sql.Array;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import com.joxette.replay.transform.ReplayMessage;
import com.joxette.replay.transform.TransformContext;
import com.joxette.replay.transform.TransformPipeline;
import com.joxette.replay.transform.steps.SqlPushdownAnalyzer;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;


/**
 * Queries the general cassette table ({@code lake.main.general_{topic}}) for a
 * specific topic, with cursor-based pagination and optional column filters.
 *
 * <h2>Table naming</h2>
 * <p>Each topic has its own DuckLake table {@code lake.main.general_{normalized_topic}},
 * created by {@link com.joxette.db.SchemaManager}.  The topic name is normalised
 * to {@code [a-z0-9_]} before constructing the table reference.
 *
 * <h2>Deduplication</h2>
 * <p>DuckDB does not enforce primary-key uniqueness, so the same
 * {@code (kafka_partition, kafka_offset)} triple may appear more than once after
 * concurrent or replayed writes. Every query uses
 * {@code QUALIFY ROW_NUMBER() OVER (PARTITION BY kafka_partition, kafka_offset
 * ORDER BY recorded_at DESC) = 1} to keep only the most-recently recorded copy.
 *
 * <h2>Cursor encoding</h2>
 * <p>The cursor encodes {@code (timestamp, partition, offset)} as URL-safe
 * base64(JSON). Keyset pagination uses jOOQ's {@code seekAfter} which generates
 * the correct tuple comparison on those three columns, matching the
 * {@code ORDER BY} of the query.
 */
@Service
public class TopicReplayService implements CassetteSource {

    private static final Logger log = LoggerFactory.getLogger(TopicReplayService.class);

    private static final int STREAM_PAGE_SIZE = 500;

    /**
     * JSONPath field names eligible for SQL pushdown in the general cassette table.
     * {@code $.topic} is excluded — the topic is encoded in the table name, not a column.
     */
    private static final Set<String> PUSHDOWN_ELIGIBLE = Set.of(
            "$.partition", "$.offset", "$.timestamp", "$.key", "$.recorded_at");

    // -------------------------------------------------------------------------
    // Field references for lake.main.general_{topic}
    // -------------------------------------------------------------------------

    private static final Field<Integer>        F_PARTITION    = DSL.field(DSL.name("kafka_partition"),  Integer.class);
    private static final Field<Long>           F_OFFSET       = DSL.field(DSL.name("kafka_offset"),     Long.class);
    private static final Field<OffsetDateTime> F_TIMESTAMP    = DSL.field(DSL.name("kafka_timestamp"),  OffsetDateTime.class);
    private static final Field<OffsetDateTime> F_RECORDED_AT  = DSL.field(DSL.name("recorded_at"),      OffsetDateTime.class);
    /** The key's text, not DuckDB's escaped BLOB text: see {@link KafkaKeyText}. */
    private static final Field<String>         F_KEY          = KafkaKeyText.SELECTED;
    private static final Field<byte[]>         F_VALUE        = DSL.field(DSL.name("kafka_value"),      byte[].class);
    private static final Field<Object>         F_HEADERS      = DSL.field(DSL.name("headers"),          Object.class);
    private static final Field<String>         F_MESSAGE_TYPE = DSL.field(DSL.name("message_type"),     String.class);

    // The page's keys (see pageSelect): named apart from the table's columns they are joined to.
    private static final Field<Integer>        PG_PARTITION   = DSL.field(DSL.name("pg_partition"),   Integer.class);
    private static final Field<Long>           PG_OFFSET      = DSL.field(DSL.name("pg_offset"),      Long.class);
    private static final Field<OffsetDateTime> PG_TIMESTAMP   = DSL.field(DSL.name("pg_timestamp"),   OffsetDateTime.class);
    private static final Field<OffsetDateTime> PG_RECORDED_AT = DSL.field(DSL.name("pg_recorded_at"), OffsetDateTime.class);

    // QUALIFY deduplication: keep the row with the latest recorded_at per
    // (kafka_partition, kafka_offset).
    private static final Condition QUALIFY_DEDUP = DSL.rowNumber().over(
            DSL.partitionBy(F_PARTITION.cast(SQLDataType.BIGINT), F_OFFSET)
               .orderBy(F_RECORDED_AT.desc())
    ).eq(1);

    private final DSLContext dsl;
    private final Connection duckDB;

    public TopicReplayService(DSLContext dsl, Connection duckDB) {
        this.dsl = dsl;
        this.duckDB = duckDB;
        // Publish the shared connection for the static retry helper — see
        // #sharedConnection for why this is process-wide state rather than a field.
        sharedConnection = duckDB;
    }

    /**
     * Returns one page of records from {@code lake.main.general_{topic}}.
     * Convenience overload — equivalent to calling the pipeline-aware variant with
     * {@link TransformPipeline#IDENTITY} (no transformation, no metadata injection).
     *
     * @param limit   max records to return; one extra is fetched internally to
     *                detect whether more pages exist
     * @param cursor  opaque cursor from the previous page, or {@code null} for
     *                the first page
     */
    public PagedResponse<CassetteRecord> query(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            int limit,
            String cursor
    ) throws SQLException {
        return query(topic, from, to, partition, offsetFrom, offsetTo, limit, cursor,
                     TransformPipeline.IDENTITY, "", Order.ASC);
    }

    /**
     * Pipeline-aware overload preserved for callers that do not supply an order.
     * Defaults to {@link Order#ASC} to keep the pre-order-param API behaviour.
     */
    public PagedResponse<CassetteRecord> query(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            int limit,
            String cursor,
            TransformPipeline pipeline,
            String replayId
    ) throws SQLException {
        return query(topic, from, to, partition, offsetFrom, offsetTo, limit, cursor,
                     pipeline, replayId, Order.ASC);
    }

    /**
     * Returns one page of records from {@code lake.main.general_{topic}}, with
     * each record passed through {@code pipeline} before inclusion in the result.
     * Records dropped by a pipeline step are excluded from the page and do not
     * count toward {@code limit}.
     *
     * @param limit    max records to return; one extra is fetched to detect more pages
     * @param cursor   opaque cursor from the previous page, or {@code null} for page 1
     * @param pipeline transform pipeline applied per-record; use
     *                 {@link TransformPipeline#IDENTITY} for no-op
     * @param replayId UUID string for this replay session, forwarded to the pipeline
     *                 for metadata header injection
     */
    public PagedResponse<CassetteRecord> query(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            int limit,
            String cursor,
            TransformPipeline pipeline,
            String replayId,
            Order order
    ) throws SQLException {
        // Push eligible filter_drop steps down to SQL before materialising rows.
        SqlPushdownAnalyzer.PushdownResult pushdown =
                SqlPushdownAnalyzer.analyze(pipeline.steps(), PUSHDOWN_ELIGIBLE);
        TransformPipeline prunedPipeline = pipeline.withSteps(pushdown.remainingSteps());

        Table<?> table = tableFor(topic);
        TopicCursor decoded = cursor != null ? TopicCursor.decode(cursor) : null;

        Condition cond = pushdown.pushdownCondition();
        if (from != null)       cond = cond.and(F_TIMESTAMP.ge(from.atOffset(ZoneOffset.UTC)));
        if (to != null)         cond = cond.and(F_TIMESTAMP.le(to.atOffset(ZoneOffset.UTC)));
        if (partition != null)  cond = cond.and(F_PARTITION.eq(partition));
        if (offsetFrom != null) cond = cond.and(F_OFFSET.ge(offsetFrom));
        if (offsetTo != null)   cond = cond.and(F_OFFSET.le(offsetTo));
        final Condition finalCond = cond;

        final String topicFinal = topic;
        List<CassetteRecord> records = withObjectStoreRetry("query:" + topic, () -> {
            synchronized (duckDB) {
                return pageSelect(table, finalCond, order, decoded, limit + 1).fetch(r -> mapRecord(topicFinal, r));
            }
        });

        if (!prunedPipeline.isIdentity()) {
            List<CassetteRecord> transformed = new ArrayList<>();
            for (CassetteRecord r : records) {
                List<ReplayMessage> results = prunedPipeline.apply(new ReplayMessage(r), replayId);
                results.stream().map(ReplayMessage::toCassetteRecord).forEach(transformed::add);
            }
            records = transformed;
        }

        Boolean transformApplied = !pipeline.steps().isEmpty() ? Boolean.TRUE : null;
        return buildPage(records, limit,
                r -> new TopicCursor(r.timestamp(), r.partition(), r.offset()).encode(),
                transformApplied);
    }

    /**
     * One page's statement, reading the message bodies late: the inner select drops duplicates, seeks and limits over
     * the key columns only (a blocking window over the bodies of everything after the cursor took gigabytes per page),
     * then the page's rows are joined back on their key, {@code kafka_timestamp} (whose join filter prunes the second
     * scan to the page's span) and {@code recorded_at} (the very copy the dedup kept). Copies that share even their
     * {@code recorded_at} are one row again through the outer window. As the timeline's {@code StreamSql.events}.
     */
    private ResultQuery<?> pageSelect(Table<?> table, Condition cond, Order order, TopicCursor after, int rows) {
        boolean desc = order == Order.DESC;
        if (after != null) {
            // implied by the seek below, but a row comparison doesn't prune files and row groups, this does
            OffsetDateTime at = after.timestamp().atOffset(ZoneOffset.UTC);
            cond = cond.and(desc ? F_TIMESTAMP.le(at) : F_TIMESTAMP.ge(at));
        }
        var keys = dsl
                .select(F_PARTITION.as(PG_PARTITION), F_OFFSET.as(PG_OFFSET), F_TIMESTAMP.as(PG_TIMESTAMP),
                        F_RECORDED_AT.as(PG_RECORDED_AT))
                .from(table)
                .where(cond)
                .qualify(QUALIFY_DEDUP)
                .orderBy(desc ? F_TIMESTAMP.desc() : F_TIMESTAMP.asc(),
                         desc ? F_PARTITION.desc() : F_PARTITION.asc(),
                         desc ? F_OFFSET.desc()    : F_OFFSET.asc());
        // jOOQ's seekAfter is direction-aware: it generates (cols) > (vals) for ASC and (cols) < (vals) for DESC.
        Table<?> page = (after == null
                ? keys.limit(rows)
                : keys.seekAfter(after.timestamp().atOffset(ZoneOffset.UTC), after.partition(), after.offset()).limit(rows))
                .asTable("pg");
        return dsl
                .select(F_PARTITION, F_OFFSET, F_TIMESTAMP, F_RECORDED_AT, F_KEY, F_VALUE, F_HEADERS, F_MESSAGE_TYPE)
                .from(page)
                .join(table).on(F_PARTITION.eq(PG_PARTITION), F_OFFSET.eq(PG_OFFSET),
                                F_TIMESTAMP.eq(PG_TIMESTAMP), F_RECORDED_AT.eq(PG_RECORDED_AT))
                .qualify(DSL.rowNumber().over(DSL.partitionBy(PG_PARTITION, PG_OFFSET)).eq(1))
                .orderBy(desc ? PG_TIMESTAMP.desc() : PG_TIMESTAMP.asc(),
                         desc ? PG_PARTITION.desc() : PG_PARTITION.asc(),
                         desc ? PG_OFFSET.desc()    : PG_OFFSET.asc());
    }

    /** Test seam: the first page's statement. */
    String pageSql(String topic, Order order, int limit) {
        return dsl.render(pageSelect(tableFor(topic), DSL.noCondition(), order, null, limit + 1));
    }

    /** The first messages of a window, and whether it holds more. */
    public record FirstRecords(List<CassetteRecord> records, boolean truncated) {}

    /**
     * The first {@code max} messages in {@code [from, to]} by timestamp, in one statement on {@code executor}: never on
     * the shared connection, within the executor's timeout, and stopped by the calling request's cancel.
     */
    public FirstRecords loadFirst(StreamQueryExecutor executor, String topic, Instant from, Instant to, int max) {
        Condition cond = DSL.noCondition();
        if (from != null) cond = cond.and(F_TIMESTAMP.ge(from.atOffset(ZoneOffset.UTC)));
        if (to != null)   cond = cond.and(F_TIMESTAMP.le(to.atOffset(ZoneOffset.UTC)));
        ResultQuery<?> select = pageSelect(tableFor(topic), cond, Order.ASC, null, max + 1);
        List<CassetteRecord> records = executor.query(new SqlQuery(dsl.render(select), select.getBindValues()),
                rs -> dsl.fetch(rs, select.fields()).map(r -> mapRecord(topic, r)));
        return records.size() > max
                ? new FirstRecords(List.copyOf(records.subList(0, max)), true)
                : new FirstRecords(records, false);
    }

    /**
     * Streams all matching records through {@code sink} by internally paginating.
     * Convenience overload — equivalent to calling the pipeline-aware variant with
     * {@link TransformPipeline#IDENTITY} (no transformation, no metadata injection).
     */
    @Override
    public void streamAll(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            Consumer<CassetteRecord> sink
    ) throws SQLException {
        streamAll(topic, from, to, partition, offsetFrom, offsetTo, sink,
                  TransformPipeline.IDENTITY, "", Order.ASC);
    }

    /**
     * Streams all matching records through {@code sink}, applying {@code pipeline}
     * to each record before passing it to the sink. Records dropped by the pipeline
     * are silently skipped. Pages are fetched and released between iterations.
     *
     * <p>A single {@link TransformContext} is shared across all messages in the stream,
     * enabling stateful steps such as {@code time_compress}.  After each
     * {@link TransformPipeline#apply} call, this method sleeps
     * {@link TransformContext#getPendingSleep()} before passing the record to
     * {@code sink} — this is what makes compressed-time replays honour their factor.
     * Paginated paths ({@link #query}) use a throwaway per-message context and never
     * sleep.
     *
     * @param pipeline  transform pipeline applied per-record
     * @param replayId  UUID string for this replay session
     */
    public void streamAll(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            Consumer<CassetteRecord> sink,
            TransformPipeline pipeline,
            String replayId
    ) throws SQLException {
        streamAll(topic, from, to, partition, offsetFrom, offsetTo, sink, pipeline, replayId,
                  Order.ASC, null, null);
    }

    /**
     * ASC-compatible overload used by follow-mode callers that predate the
     * {@link Order} parameter.  New call-sites should pass {@link Order}
     * explicitly via the direction-aware overload below.
     */
    public void streamAll(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            Consumer<CassetteRecord> sink,
            TransformPipeline pipeline,
            String replayId,
            FollowSubscription<CassetteRecord, TopicCursor> follow,
            FollowHooks<CassetteRecord> hooks
    ) throws SQLException {
        streamAll(topic, from, to, partition, offsetFrom, offsetTo, sink, pipeline, replayId,
                  Order.ASC, follow, hooks);
    }

    /**
     * Direction-aware overload.  ASC paginates oldest→newest via
     * {@code seekAfter}; DESC paginates newest→oldest via {@code seekBefore}.
     * Live-tail records (when {@code follow} is non-null) are emitted after the
     * historical drain in arrival order — the client is responsible for
     * positioning them at the head of its list when {@code order==DESC}.
     */
    public void streamAll(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            Consumer<CassetteRecord> sink,
            TransformPipeline pipeline,
            String replayId,
            Order order
    ) throws SQLException {
        streamAll(topic, from, to, partition, offsetFrom, offsetTo, sink, pipeline, replayId,
                  order, null, null);
    }

    /**
     * Streams historical records then, if {@code follow} is non-null, enters a
     * live loop fed by {@code follow}.
     *
     * <p>Each emitted record advances {@code follow.lastEmittedCursor} so the
     * post-drain {@link FollowSubscription#drainBuffered(Consumer)} call can
     * skip any buffered duplicates captured while the drain was still running.
     *
     * @param follow           subscription created before the drain started, or
     *                         {@code null} for the legacy non-follow behavior
     * @param onHistoricalEnd  optional callback invoked exactly once, between
     *                         the last historical record and the first live
     *                         record.  Used by the handler to emit a
     *                         {@code follow} preamble event.  Ignored when
     *                         {@code follow} is {@code null}.
     * @param heartbeat        optional callback invoked when the live loop
     *                         times out waiting for the next record.  Used by
     *                         the handler to emit a heartbeat event.  Ignored
     *                         when {@code follow} is {@code null}.
     */
    public void streamAll(
            String topic,
            Instant from, Instant to,
            Integer partition,
            Long offsetFrom, Long offsetTo,
            Consumer<CassetteRecord> sink,
            TransformPipeline pipeline,
            String replayId,
            Order order,
            FollowSubscription<CassetteRecord, TopicCursor> follow,
            FollowHooks<CassetteRecord> hooks
    ) throws SQLException {
        Consumer<CassetteRecord> tracked = follow == null
                ? sink
                : r -> { sink.accept(r); follow.onEmitted(r); };

        if (pipeline.isIdentity()) {
            // Fast path: no per-record overhead, no context needed
            String pageCursor = null;
            do {
                PagedResponse<CassetteRecord> page =
                        query(topic, from, to, partition, offsetFrom, offsetTo,
                              STREAM_PAGE_SIZE, pageCursor,
                              TransformPipeline.IDENTITY, "", order);
                page.data().forEach(tracked);
                pageCursor = page.nextCursor();
                if (!page.hasMore()) break;
            } while (true);
        } else {
            // Per-record path: shared context for stateful steps (e.g. time_compress)
            TransformContext ctx = new TransformContext();
            String pageCursor = null;
            do {
                PagedResponse<CassetteRecord> rawPage =
                        query(topic, from, to, partition, offsetFrom, offsetTo,
                              STREAM_PAGE_SIZE, pageCursor,
                              TransformPipeline.IDENTITY, "", order);
                for (CassetteRecord r : rawPage.data()) {
                    Optional<ReplayMessage> result =
                            pipeline.apply(new ReplayMessage(r), replayId, ctx);
                    sleepPending(ctx);
                    result.map(ReplayMessage::toCassetteRecord).ifPresent(tracked);
                }
                pageCursor = rawPage.nextCursor();
                if (!rawPage.hasMore()) break;
            } while (true);
        }

        if (follow == null) return;

        if (hooks != null) hooks.onHistoricalEnd();

        follow.drainBuffered(sink);

        Duration heartbeat = hooks != null ? hooks.heartbeatInterval() : Duration.ofSeconds(15);
        while (!follow.isOverflowed()) {
            CassetteRecord next;
            try {
                next = follow.awaitNext(heartbeat);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (next == null) {
                if (hooks != null) hooks.onHeartbeat();
            } else {
                sink.accept(next);
            }
        }
        if (hooks != null) hooks.onOverflow();
    }

    /**
     * Sleeps for {@link TransformContext#getPendingSleep()} if non-zero.
     * On interrupt, restores the interrupt flag and returns immediately.
     */
    private static void sleepPending(TransformContext ctx) {
        Duration sleep = ctx.getPendingSleep();
        if (sleep.isZero()) return;
        try {
            Thread.sleep(sleep);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // -------------------------------------------------------------------------
    // Table reference
    // -------------------------------------------------------------------------

    /**
     * Builds a jOOQ {@link Table} reference for the per-topic general cassette:
     * {@code lake.main.general_{normalized_topic}}.
     */
    private static Table<?> tableFor(String topic) {
        String tableName = "general_" + normalizeTopicName(topic);
        return DSL.table(DSL.name("lake", "main", tableName));
    }

    /**
     * Normalises a topic name to {@code [a-z0-9_]}, matching
     * .
     */
    static String normalizeTopicName(String topic) {
        return topic.toLowerCase().replaceAll("[^a-z0-9_]", "_");
    }

    // -------------------------------------------------------------------------
    // Cassette summary
    // -------------------------------------------------------------------------

    private static final int SUMMARY_TOP_N = 20;

    /**
     * Returns a dimension-cardinality breakdown (by partition and message type)
     * for this topic's general cassette, optionally scoped to a time window.
     * Deduplicates the same way {@link #query} does (QUALIFY {@code ROW_NUMBER()}
     * over {@code (kafka_partition, kafka_offset)}, keeping the most recently
     * recorded row) before counting, so at-least-once Kafka duplicates aren't
     * double-counted.
     */
    public CassetteSummary getTopicSummary(String topic, Instant from, Instant to) throws SQLException {
        Table<?> table = tableFor(topic);
        Condition cond = DSL.noCondition();
        if (from != null) cond = cond.and(F_TIMESTAMP.ge(from.atOffset(ZoneOffset.UTC)));
        if (to != null)   cond = cond.and(F_TIMESTAMP.le(to.atOffset(ZoneOffset.UTC)));
        final Condition finalCond = cond;

        return withObjectStoreRetry("summary:" + topic, () -> {
            synchronized (duckDB) {
                var deduped = dsl.select(F_PARTITION, F_MESSAGE_TYPE)
                        .from(table)
                        .where(finalCond)
                        .qualify(QUALIFY_DEDUP)
                        .asTable("deduped");
                Field<Integer> dPartition   = deduped.field(F_PARTITION);
                Field<String>  dMessageType = deduped.field(F_MESSAGE_TYPE);

                int totalRecords = dsl.fetchCount(deduped);

                var partitionRows = dsl.select(dPartition.cast(String.class), DSL.count())
                        .from(deduped)
                        .groupBy(dPartition)
                        .orderBy(DSL.count().desc())
                        .limit(SUMMARY_TOP_N + 1)
                        .fetch();

                var messageTypeRows = dsl.select(dMessageType, DSL.count())
                        .from(deduped)
                        .groupBy(dMessageType)
                        .orderBy(DSL.count().desc())
                        .limit(SUMMARY_TOP_N + 1)
                        .fetch();

                return new CassetteSummary(totalRecords, from, to, Map.of(
                        "partition", toValueCounts(partitionRows, totalRecords),
                        "messageType", toValueCounts(messageTypeRows, totalRecords)));
            }
        });
    }

    /**
     * Converts a {@code SELECT value, COUNT(*) ... LIMIT TOP_N+1} result into a
     * capped {@link ValueCount} list, folding anything beyond {@link #SUMMARY_TOP_N}
     * into a single {@code "__other__"} entry so a high-cardinality dimension
     * doesn't blow up the response.
     */
    static List<ValueCount> toValueCounts(Result<Record2<String, Integer>> rows, long total) {
        List<ValueCount> out = new ArrayList<>();
        long topSum = 0;
        int n = Math.min(rows.size(), SUMMARY_TOP_N);
        for (int i = 0; i < n; i++) {
            String value = rows.get(i).value1();
            int count = rows.get(i).value2();
            out.add(new ValueCount(value, count));
            topSum += count;
        }
        if (rows.size() > SUMMARY_TOP_N) {
            out.add(new ValueCount("__other__", total - topSum));
        }
        return out;
    }

    // -------------------------------------------------------------------------
    // Record mapping
    // -------------------------------------------------------------------------

    private static CassetteRecord mapRecord(String topic, Record r) {
        try {
            return new CassetteRecord(
                    topic,
                    r.get(F_PARTITION),
                    r.get(F_OFFSET),
                    r.get(F_TIMESTAMP).toInstant(),
                    r.get(F_RECORDED_AT).toInstant(),
                    r.get(F_KEY),
                    encodeBlob(r.get(F_VALUE)),
                    mapHeaders(r.get(F_HEADERS)),
                    r.get(F_MESSAGE_TYPE)
            );
        } catch (SQLException e) {
            throw new DataAccessException("Failed to map cassette record headers", e);
        }
    }

    // -------------------------------------------------------------------------
    // Package-visible helpers (used by EntityReplayService)
    // -------------------------------------------------------------------------

    public static final int OBJECT_STORE_RETRY_ATTEMPTS = 4;
    public static final long OBJECT_STORE_RETRY_BASE_DELAY_MS = 500;

    /**
     * Fail-fast gate shared by every {@code withObjectStoreRetry} call: opened once a
     * call exhausts its retry budget, so concurrent callers (e.g. the several REST
     * calls one entity-detail page fires) don't each independently retry-and-fail
     * against the same confirmed outage. See {@link ObjectStoreCircuitBreaker}'s
     * javadoc for the full rationale. 5s cooldown: long enough to collapse a page
     * load's simultaneous calls into one failure, short enough that the very next
     * unrelated request re-checks reality rather than staying stuck on stale state.
     */
    private static final ObjectStoreCircuitBreaker OBJECT_STORE_CIRCUIT =
            new ObjectStoreCircuitBreaker(Duration.ofSeconds(5));

    /** Test seam: force-closes the shared circuit breaker between tests. */
    static void resetObjectStoreCircuitForTests() {
        OBJECT_STORE_CIRCUIT.resetForTests();
    }

    /**
     * The process-wide shared DuckDB connection, published by this bean's constructor so
     * that the static {@link #withObjectStoreRetry} can roll it back between attempts.
     *
     * <p>Static for the same reason {@link #OBJECT_STORE_CIRCUIT} is: there is exactly
     * one shared connection per process by design (see "DuckDB Connection Model" in
     * {@code CLAUDE.md}), and both {@code TopicReplayService} and
     * {@code EntityReplayService} feed the same static retry helper. {@code null} in
     * unit tests that exercise the retry logic without a database, where there is no
     * connection to heal.
     */
    private static volatile Connection sharedConnection;

    /**
     * Rolls back any transaction a failed attempt left open on the shared connection.
     *
     * <p>This is the choke point that makes every read path safe: without it, attempt 1's
     * genuine {@code IO Error} could abort a transaction that was open on the shared
     * connection, and from then on every statement — this retry's next attempt, the
     * recording pipeline's {@code known_entities} upsert on a completely different
     * thread, the next HTTP request — failed with "Current transaction is aborted" until
     * the process was restarted.
     *
     * <p>Runs after the failing attempt has released the connection monitor, and
     * re-acquires it, so it can never roll back a transaction another thread is still
     * inside: every transaction in this application is opened and closed while holding
     * that same monitor.
     */
    private static void healSharedConnection(String description) {
        Connection conn = sharedConnection;
        if (conn != null) {
            DuckDbSession.rollbackQuietly(conn, description);
        }
    }

    /**
     * Runs {@code query} (a jOOQ fetch/fetchOne call, typically wrapping its own
     * {@code synchronized (duckDB)} block so each retry re-acquires the lock fresh),
     * retrying up to {@link #OBJECT_STORE_RETRY_ATTEMPTS} times on a transient
     * object-storage I/O failure — DuckDB's httpfs prefixes these with
     * {@code "IO Error:"} (verified against real production failures: RustFS/MinIO
     * briefly dropping a connection mid-request, e.g. {@code "Server returned
     * nothing (no headers, no data)"} or {@code "Timeout was reached"}).
     *
     * <p>Non-I/O {@link DataAccessException}s (bad SQL, missing columns, etc.) are
     * real bugs, not transient — those are rethrown immediately, unretried.
     *
     * <p>If every attempt fails with a transient I/O error, throws
     * {@link UpstreamUnavailableException} (503, typed) instead of leaking the raw
     * {@link DataAccessException} up to {@code GlobalExceptionHandler}'s generic
     * 500 fallback — and opens {@link #OBJECT_STORE_CIRCUIT} so the next caller
     * doesn't pay the same retry budget again while the outage is still fresh.
     */
    static <T> T withObjectStoreRetry(String description, Supplier<T> query) {
        return withObjectStoreRetry(description, query, OBJECT_STORE_RETRY_BASE_DELAY_MS);
    }

    /** Test seam: {@code baseDelayMs} lets tests skip the real backoff wait. */
    static <T> T withObjectStoreRetry(String description, Supplier<T> query, long baseDelayMs) {
        if (OBJECT_STORE_CIRCUIT.isOpen()) {
            Throwable cause = OBJECT_STORE_CIRCUIT.lastFailure();
            log.warn("{}: object-store circuit is open (recent confirmed outage), failing fast without retrying",
                    description);
            throw UpstreamUnavailableException.objectStore(description + " (circuit open)", cause);
        }
        DataAccessException lastError = null;
        for (int attempt = 1; attempt <= OBJECT_STORE_RETRY_ATTEMPTS; attempt++) {
            try {
                T result = query.get();
                OBJECT_STORE_CIRCUIT.recordSuccess();
                return result;
            } catch (DataAccessException e) {
                // Always heal first, even when we are about to rethrow: a failure that
                // is a real bug can leave the connection just as wedged as a transient
                // one, and the next caller has no way to recover it.
                healSharedConnection(description);
                if (!isTransientObjectStoreError(e)) throw e;
                lastError = e;
                if (attempt < OBJECT_STORE_RETRY_ATTEMPTS) {
                    log.warn("{}: transient object-store I/O error on attempt {}/{}, retrying: {}",
                            description, attempt, OBJECT_STORE_RETRY_ATTEMPTS, e.getMessage());
                    sleepBackoff(computeBackoffMs(baseDelayMs, attempt));
                }
            }
        }
        OBJECT_STORE_CIRCUIT.recordFailure(lastError);
        throw UpstreamUnavailableException.objectStore(description, lastError);
    }

    /**
     * Exponential backoff delay before retry attempt {@code attempt + 1}:
     * {@code baseDelayMs * 2^(attempt-1)} — e.g. with the default 500ms base,
     * 500ms / 1s / 2s between the 4 attempts (~3.5s of total patience).
     */
    public static long computeBackoffMs(long baseDelayMs, int attempt) {
        return baseDelayMs * (1L << (attempt - 1));
    }

    /**
     * A failure worth another attempt: a genuine object-store I/O error, or the
     * knock-on {@code "Current transaction is aborted"} that a previous failure left on
     * the shared connection.
     *
     * <p>The second case is what turned a momentary RustFS hiccup into an unhandled
     * 500: attempt 1 failed with a real {@code IO Error} and aborted a transaction that
     * had been leaked on the shared connection, so attempt 2 failed with
     * {@code "Current transaction is aborted"} — which matched no known object-store
     * pattern and was therefore rethrown as a bug, unretried, with the circuit breaker
     * never getting a chance to open.  {@link com.joxette.db.DuckDbSession} now rolls
     * that transaction back on the way out of the failing attempt, so retrying is both
     * safe and the right thing to do.
     */
    public static boolean isTransientObjectStoreError(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String msg = t.getMessage();
            if (msg != null && msg.contains("IO Error")) return true;
        }
        return DuckDbErrors.isAbortedTransaction(e);
    }

    public static void sleepBackoff(long delayMs) {
        if (delayMs <= 0) return;
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static String encodeBlob(byte[] bytes) {
        return bytes == null ? null
                : Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * Maps the {@code headers} column ({@code STRUCT(key VARCHAR, value VARCHAR)[]})
     * from a jOOQ record into a list of {@link CassetteRecord.Header}.
     *
     * <p>Both key and value are plain strings — no base64 encoding is applied here.
     * Values that were originally non-UTF-8 binary were base64-encoded on write
     * (see {@code CassetteBatchWriter.decodeHeaderValue}); that encoding is preserved
     * verbatim in the response so callers can detect and decode if needed.
     */
    @SuppressWarnings("unchecked")
    public static List<CassetteRecord.Header> mapHeaders(Object headersObj) throws SQLException {
        if (headersObj == null) return List.of();
        Object[] arr;
        if (headersObj instanceof Array sqlArray) {
            arr = (Object[]) sqlArray.getArray();
        } else if (headersObj instanceof Object[] objArr) {
            arr = objArr;
        } else {
            return List.of();
        }
        List<CassetteRecord.Header> headers = new ArrayList<>(arr.length);
        for (Object elem : arr) {
            // DuckDB 1.5.x JDBC returns STRUCT elements as DuckDBStruct (not Map).
            Map<?, ?> struct = switch (elem) {
                case Map<?, ?> m         -> m;
                case DuckDBStruct ds     -> ds.getMap();
                default                  -> null;
            };
            if (struct != null) {
                String key   = (String) struct.get("key");
                // value is VARCHAR — no BLOB cast or base64 encoding needed
                String value = struct.get("value") instanceof String s ? s : "";
                headers.add(new CassetteRecord.Header(key, value));
            }
        }
        return headers;
    }

    static <T> PagedResponse<T> buildPage(
            List<T> fetched, int limit, Function<T, String> cursorOf) {
        return buildPage(fetched, limit, cursorOf, null);
    }

    static <T> PagedResponse<T> buildPage(
            List<T> fetched, int limit, Function<T, String> cursorOf, Boolean transformApplied) {
        boolean hasMore = fetched.size() > limit;
        List<T> data = hasMore ? new ArrayList<>(fetched.subList(0, limit)) : fetched;
        String nextCursor = hasMore ? cursorOf.apply(data.getLast()) : null;
        return new PagedResponse<>(data, nextCursor, hasMore, transformApplied, null);
    }
}
