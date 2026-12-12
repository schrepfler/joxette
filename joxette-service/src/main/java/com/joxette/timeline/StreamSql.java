package com.joxette.timeline;

import com.joxette.replay.MessageRouter;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Builds every stream timeline statement. Identifiers in the SQL text come only from
 * validated topic names (via {@link com.joxette.db.SchemaManager#normalize}) and validated
 * entity types; every value, header key and JSON path is a bound parameter.
 */
public final class StreamSql {

    /** An entity type routed from the source topics and its configured bucket count. */
    public record EntityTypeBuckets(String type, int buckets) {}

    static final String EPOCH = "TIMESTAMPTZ '1970-01-01 00:00:00+00'";
    public static final String KEY_TEXT = "COALESCE(TRY(decode(kafka_key)), base64(kafka_key))";
    static final String VALUE_TEXT = "TRY(decode(kafka_value))";
    /** The columns of an events row ({@code kafka_value, headers} only on request). */
    private static final String EVENT_COLUMNS = "topic, kafka_partition, kafka_offset, ts_us, ra_us, key_text, message_type, lane, colour, entity_id, preview";
    private static final Pattern ENTITY_TYPE = Pattern.compile("[a-z][a-z0-9_]*");

    /**
     * Entity lanes from the general tables (spec 8.3, task C4) are DEFERRED: their arm split needs a message's general
     * and entity rows to always carry the same stamp, which the writer and several delete paths don't guarantee. The
     * code is kept for a future design, but only an instance made by {@link #withDeferredLanesFromGeneral()} (tests)
     * acts on {@link IndexRead#lanesFromGeneral()}; the production instance ignores it.
     */
    private final boolean lanesFromGeneralEnabled;

    /** The arm I / arm F conditions and the base-scan restriction; {@link IndexArmPredicates#IX_STAMP} in production. */
    private final IndexArmPredicates predicates;

    /**
     * Tests and benchmarks only: build {@link #events} as it was before the late fetch, every column carried through the
     * dedup window (the reference the late-fetch statement must equal; see {@link #withWideEvents()}).
     */
    private final boolean wideEvents;

    public StreamSql() {
        this(false, IndexArmPredicates.IX_STAMP, false);
    }

    private StreamSql(boolean lanesFromGeneralEnabled, IndexArmPredicates predicates, boolean wideEvents) {
        this.lanesFromGeneralEnabled = lanesFromGeneralEnabled;
        this.predicates = java.util.Objects.requireNonNull(predicates, "predicates");
        this.wideEvents = wideEvents;
    }

    /** Tests only: an instance that acts on the deferred {@link IndexRead#lanesFromGeneral()}. */
    static StreamSql withDeferredLanesFromGeneral() {
        return new StreamSql(true, IndexArmPredicates.IX_STAMP, false);
    }

    /**
     * Tests and benchmarks only: this instance with {@link #events} built the way it was before the late fetch (every
     * column of every row in the window carried through the dedup window, then ORDER BY ... LIMIT). Same answers, far
     * slower on a large window; the exactness tests compare the two.
     */
    StreamSql withWideEvents() {
        return new StreamSql(lanesFromGeneralEnabled, predicates, true);
    }

    /**
     * Benchmarks and tests: a new instance writing the index arms and base-scan restriction with {@code p} (the index
     * read-cost benchmark runs these statements against other physical layouts). Production uses {@code new StreamSql()}
     * ({@link IndexArmPredicates#IX_STAMP}); {@link IndexArmPredicates#METADATA} gives the statements as they were before
     * general tables had {@code ix_stamp}.
     */
    public StreamSql withArmPredicates(IndexArmPredicates p) {
        return new StreamSql(lanesFromGeneralEnabled, p, wideEvents);
    }

    // ------------------------------------------------------------------ config tables

    public SqlQuery topicConfigs(List<String> topics) {
        return new SqlQuery("SELECT topic, mode, paused FROM topic_configs WHERE topic IN (" + placeholders(topics.size()) + ")",
                new ArrayList<>(topics));
    }

    public SqlQuery entityTypeBuckets(String type) {
        return new SqlQuery("SELECT bucket_count FROM entity_type_configs WHERE entity_type = ?", List.of(type));
    }

    public SqlQuery entitySourceTopics(String type) {
        return new SqlQuery("SELECT DISTINCT topic FROM entity_source_mappings WHERE entity_type = ? ORDER BY topic", List.of(type));
    }

    public SqlQuery entityTypesForTopics(List<String> topics) {
        return new SqlQuery("SELECT DISTINCT entity_type FROM entity_source_mappings WHERE topic IN ("
                + placeholders(topics.size()) + ") ORDER BY entity_type", new ArrayList<>(topics));
    }

    /** Entity types routed from {@code topics}, with their configured bucket counts (NULL when unset). */
    public SqlQuery entityTypeBucketsForTopics(List<String> topics) {
        return new SqlQuery("SELECT m.entity_type AS entity_type, max(c.bucket_count) AS bucket_count"
                + " FROM entity_source_mappings m LEFT JOIN entity_type_configs c ON c.entity_type = m.entity_type"
                + " WHERE m.topic IN (" + placeholders(topics.size()) + ") GROUP BY m.entity_type ORDER BY m.entity_type",
                new ArrayList<>(topics));
    }

    /** A cheap read of the config tables: the follow stream's catalog health probe. */
    public SqlQuery probe() {
        return new SqlQuery("SELECT count(*) AS n FROM topic_configs", List.of());
    }

    // ------------------------------------------------------------------ density

    public SqlQuery density(ResolvedSource src, StreamQuery q, long stepSeconds, Instant alignedFrom, Instant alignedTo) {
        return density(src, q, stepSeconds, alignedFrom, alignedTo, IndexRead.NONE);
    }

    /** {@link #density(ResolvedSource, StreamQuery, long, Instant, Instant)} reading the metadata index per {@code index}. */
    public SqlQuery density(ResolvedSource src, StreamQuery q, long stepSeconds, Instant alignedFrom, Instant alignedTo,
                            IndexRead index) {
        Sql s = sql(index);
        s.armFilters = q.serverFilters();
        s.entityFilters(src, alignedFrom, alignedTo);
        s.generalLanes = lanesFromGeneralEnabled && generalLanes(s, src, q.serverFilters(), q.lanesBy(), q.colourBy());
        s.text("WITH src AS (");
        source(s, src, alignedFrom, alignedTo);
        s.text("), keyed AS (SELECT ");
        value(s, q.lanesBy());
        s.text(" AS lane, ");
        colour(s, q.colourBy());
        s.text(" AS colour, epoch_ms(time_bucket(to_seconds(").param("CAST(? AS BIGINT)", stepSeconds)
         .text("), kafka_timestamp, " + EPOCH + ")) AS t FROM src");
        where(s, src, q.serverFilters(), alignedFrom, alignedTo);
        s.text("), counted AS (SELECT lane, colour, t, count(*) AS n FROM keyed GROUP BY lane, colour, t)");
        s.text(", totals AS (SELECT lane, sum(n) AS total, ");
        if (q.pinned().isEmpty()) {
            s.text("FALSE");
        } else {
            s.text("(lane IN (");
            for (int i = 0; i < q.pinned().size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", q.pinned().get(i));
            }
            s.text("))");
        }
        s.text(" AS is_pinned");
        if (!q.keep().isEmpty()) {
            // kept values that have events rank ahead of the other unpinned lanes; without events they have no row here
            s.text(", (lane IN (");
            for (int i = 0; i < q.keep().size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", q.keep().get(i));
            }
            s.text(")) AS is_kept");
        }
        s.text(" FROM counted GROUP BY lane)");
        s.text(", ranked AS (SELECT lane, total, is_pinned,"
                + " row_number() OVER (PARTITION BY is_pinned ORDER BY "
                + (q.keep().isEmpty() ? "" : "is_kept DESC, ") + "total DESC, lane) AS rnk FROM totals)");
        // pinned values take their slots even when they have no events, so the rest share what is left
        s.text(", kept AS (SELECT lane, total, is_pinned OR rnk <= ")
         .param("CAST(? AS INTEGER)", StreamLimits.MAX_LANES - q.pinned().size()).text(" AS keep FROM ranked)");
        s.text(" SELECT CASE WHEN k.keep THEN c.lane END AS lane, c.colour, c.t, CAST(sum(c.n) AS BIGINT) AS n,"
                + " (SELECT count(*) FROM kept WHERE NOT keep) AS other_values"
                + " FROM counted c JOIN kept k ON c.lane = k.lane"
                + " GROUP BY 1, 2, 3 ORDER BY 1 NULLS LAST, 3, 2");
        return s.build();
    }

    /**
     * Source-topic events in [from, to) with no row in {@code src.entityLanes()}'s table. Hide filters are not applied.
     */
    public SqlQuery unattributed(ResolvedSource src, Instant from, Instant to) {
        Sql s = sql();
        s.text("WITH src AS (");
        source(s, src.withEntityLanes(null), from, to);
        s.text(") SELECT count(*) AS n FROM src WHERE NOT EXISTS (SELECT 1 FROM " + src.entityLanes().table()
                + " x WHERE x.topic = src.topic AND x.kafka_partition = src.kafka_partition AND x.kafka_offset = src.kafka_offset");
        window(s, from, to);   // unqualified kafka_timestamp binds to x here: prunes the entity table's files
        s.text(")");
        return s.build();
    }

    /**
     * {@link #unattributed(ResolvedSource, Instant, Instant)} with the index (spec 8.3): when entity lanes read the general
     * tables ({@link IndexRead#lanesFromGeneral()}), arm I rows count when their metadata has no id of the lane type, and
     * every other row is probed as today. Without that it is today's statement. DEFERRED with lanes from the general
     * tables: the production instance always gives today's statement.
     */
    public SqlQuery unattributed(ResolvedSource src, Instant from, Instant to, IndexRead index) {
        if (!lanesFromGeneralEnabled || index == null || !index.active() || !index.lanesFromGeneral()) {
            return unattributed(src, from, to);
        }
        String member = IndexRead.entityMember(src.entityLanes().type());
        Sql s = sql(index);
        s.text("WITH src AS (");
        List<ResolvedSource.TopicTable> topics = src.topics();
        for (int i = 0; i < topics.size(); i++) {
            if (i > 0) s.text(" UNION ALL ");
            s.text("SELECT ").param("CAST(? AS VARCHAR)", topics.get(i).topic())
             .text(" AS topic, kafka_partition, kafka_offset, COALESCE(");
            armCondition(s, null);
            s.text(", FALSE) AS ix_arm, " + member + " IS NULL AS ix_unrouted FROM " + topics.get(i).table() + " WHERE TRUE");
            window(s, from, to);
        }
        s.text(") SELECT (SELECT count(*) FROM src WHERE ix_arm AND ix_unrouted) + (SELECT count(*) FROM src WHERE NOT ix_arm"
                + " AND NOT EXISTS (SELECT 1 FROM " + src.entityLanes().table() + " x WHERE x.topic = src.topic"
                + " AND x.kafka_partition = src.kafka_partition AND x.kafka_offset = src.kafka_offset");
        entityWindow(s, from, to);
        s.text(")) AS n");
        return s.build();
    }

    /**
     * Whether this density or values statement reads entity lanes from the general tables in arm I (spec 8.3): an active
     * read that asks for it, on entity lanes, unless the statement reads {@code messageType} (lanes, colour, dimension
     * or a filter): an entity row's {@code message_type} is the matcher's label, which {@code metadata} doesn't carry.
     */
    private static boolean generalLanes(Sql s, ResolvedSource src, List<StreamFilter> filters, StreamDimension a,
                                        StreamDimension b) {
        if (!s.index.active() || !s.index.lanesFromGeneral() || src.entityLanes() == null) return false;
        if (isMessageType(a) || isMessageType(b)) return false;
        return filters.stream().noneMatch(f -> isMessageType(f.key()));
    }

    private static boolean isMessageType(StreamDimension d) {
        return d != null && d.kind() == StreamDimension.Kind.MESSAGE_TYPE;
    }

    // ------------------------------------------------------------------ events

    /**
     * Events after {@code after} (exclusive) in {@code (kafka_timestamp, topic, partition, offset)}
     * order. Callers pass {@code limit + 1} to detect a further page. With dim chips a {@code dimmed} column, computed in an
     * outer select over the page's rows only, says whether the row misses one ({@link #sqlDims}); they select nothing.
     *
     * <p>Late fetch: filters, find, the dedup (newest {@code recorded_at} per key), the cursor and {@code ORDER BY ... LIMIT}
     * run over the key columns only; the page's rows are then joined back to {@code src} on key, {@code kafka_timestamp}
     * and {@code recorded_at} for every other column. The same answers as carrying every column through the dedup window
     * ({@link #withWideEvents()}), without reading the window's values and headers.
     *
     * @param findEntityTypes entity types routed from the source topics, with bucket counts; used by {@code find=entity:}
     */
    public SqlQuery events(ResolvedSource src, StreamQuery q, StreamCursor after, int limit, StreamFind find,
                           List<EntityTypeBuckets> findEntityTypes) {
        return events(src, q, after, limit, find, findEntityTypes, true);
    }

    /** @param withRaw whether to select {@code kafka_value} and {@code headers} (only entity attribution reads them) */
    public SqlQuery events(ResolvedSource src, StreamQuery q, StreamCursor after, int limit, StreamFind find,
                           List<EntityTypeBuckets> findEntityTypes, boolean withRaw) {
        return events(src, q, after, limit, find, findEntityTypes, withRaw, IndexRead.NONE);
    }

    /** {@link #events(ResolvedSource, StreamQuery, StreamCursor, int, StreamFind, List, boolean)} reading the index per {@code index}. */
    public SqlQuery events(ResolvedSource src, StreamQuery q, StreamCursor after, int limit, StreamFind find,
                           List<EntityTypeBuckets> findEntityTypes, boolean withRaw, IndexRead index) {
        Sql s = sql(index);
        s.armFilters = q.serverFilters();
        // the row's stamp and entities, for attribution (spec 8.3): from both arms, or from the one scan without arms
        s.attribution = selectsAttribution(src, s.index);
        String meta = s.attribution ? ", ix_stamp, ix_entities" : "";
        // the matcher columns (spec 8.8), carried to the page: the dim chips' outer select judges them there
        String mx = s.matcherColumns();
        boolean dims = !q.dims().isEmpty();
        boolean jsonDims = q.dims().stream().anyMatch(d -> d.key().kind() == StreamDimension.Kind.JSON);
        if (dims) {
            // judged only on the page's rows: an outer select over the limited rows (its params come first in the text)
            // the page's columns, without the ones only the chips read (headers, value_text) unless the caller reads them
            s.text("SELECT " + EVENT_COLUMNS + (withRaw ? ", kafka_value, headers" : "") + meta + ", ");
            dimmed(s, src, q.dims());
            s.text(" AS dimmed FROM (");
        }
        // late fetch: src is read twice (the narrow dedup and the page's rows), inlined each time so that each reference
        // reads only the columns it uses
        s.text(wideEvents ? "WITH src AS (" : "WITH src AS NOT MATERIALIZED (");
        // duplicates share their kafka_timestamp, so rows before the cursor's instant can be skipped at the scan
        Instant from = q.from();
        if (after != null) {
            Instant cursorTs = Instant.ofEpochSecond(Math.floorDiv(after.timestampMicros(), 1_000_000L),
                    Math.floorMod(after.timestampMicros(), 1_000_000L) * 1_000L);
            if (from == null || cursorTs.isAfter(from)) from = cursorTs;
        }
        s.entityFilters(src, from, q.to());
        if (find != null && find.kind() == StreamFind.Kind.ENTITY && s.topicSource) {
            List<EntityTypeBuckets> types = findEntityTypes.stream().filter(t -> ENTITY_TYPE.matcher(t.type()).matches()).toList();
            if (!types.isEmpty() && types.stream().allMatch(t -> s.entityInArms(t.type()))) {
                s.armFind = find;
                s.armFindTypes = types;
                s.findFrom = q.from();
                s.findTo = q.to();
            }
        }
        source(s, src, from, q.to());
        // With entity lanes or an entity type source a message has one row per entity, so entity_id completes the key.
        // A cursor without one (an older cursor) resumes after the whole message, as before.
        boolean byEntity = rowPerEntity(src);
        if (wideEvents) {
            wideEventsTail(s, src, q, after, limit, find, findEntityTypes, withRaw, from, meta, mx, dims, jsonDims, byEntity);
            return s.build();
        }
        // (1) the narrow stage: filters, find and the dedup over the key columns only (filters may read the value, but no
        // blob is carried through the blocking window), then the cursor, the order and the limit
        s.text("), keyed AS (SELECT topic, kafka_partition, kafka_offset, entity_id, kafka_timestamp, recorded_at FROM src");
        where(s, src, q.serverFilters(), from, q.to());
        if (find != null) {
            s.text(" AND ");
            find(s, src, find, findEntityTypes, q.from(), q.to());
        }
        s.text(" QUALIFY row_number() OVER (PARTITION BY topic, kafka_partition, kafka_offset, entity_id ORDER BY recorded_at DESC) = 1)");
        s.text(", pg AS (SELECT topic AS pg_topic, kafka_partition AS pg_partition, kafka_offset AS pg_offset,"
                + " entity_id AS pg_entity_id, kafka_timestamp AS pg_ts, recorded_at AS pg_ra FROM keyed");
        cursor(s, after, byEntity);
        s.text(" ORDER BY kafka_timestamp, topic, kafka_partition, kafka_offset" + (byEntity ? ", entity_id" : "") + " LIMIT ")
         .param("CAST(? AS INTEGER)", limit);
        // (2) the late fetch: the page's rows joined back to src on their key, kafka_timestamp (the hash join's min/max
        // filter prunes the second scan to the page's span) and recorded_at (the very copy the dedup kept); copies that
        // share even their recorded_at are one row again, as the window made them.
        // The join doesn't re-check the filters or find: of twins sharing key, kafka_timestamp and recorded_at but not
        // their content, it may return one the filters dropped. Accepted: CassetteBatchWriter stamps a whole batch with
        // one recorded_at, so in-batch twins are byte-identical, and twins from different nodes in the same microsecond
        // are vanishingly rare. (StreamSqlEventsPlanTest guards the pruning.)
        s.text(") SELECT topic, kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, epoch_us(recorded_at) AS ra_us, "
                + KEY_TEXT + " AS key_text, message_type, ");
        value(s, q.lanesBy());
        s.text(" AS lane, ");
        colour(s, q.colourBy());
        s.text(" AS colour, entity_id, left(COALESCE(" + VALUE_TEXT + ", base64(kafka_value)), " + StreamLimits.PREVIEW_CHARS
                + ") AS preview" + (withRaw ? ", kafka_value, headers" : dims ? ", headers" : "")
                + (jsonDims ? ", " + VALUE_TEXT + " AS value_text" : "") + meta + mx);
        s.text(" FROM pg JOIN src ON src.topic = pg_topic AND src.kafka_partition = pg_partition"
                + " AND src.kafka_offset = pg_offset AND src.kafka_timestamp = pg_ts AND src.recorded_at = pg_ra"
                + " AND src.entity_id IS NOT DISTINCT FROM pg_entity_id"
                + " QUALIFY row_number() OVER (PARTITION BY pg_topic, pg_partition, pg_offset, pg_entity_id) = 1"
                + " ORDER BY pg_ts, pg_topic, pg_partition, pg_offset" + (byEntity ? ", pg_entity_id" : ""));
        if (dims) s.text(") page ORDER BY ts_us, topic, kafka_partition, kafka_offset" + (byEntity ? ", entity_id" : ""));
        return s.build();
    }

    /** The events statement before the late fetch ({@link #withWideEvents()}), from after the {@code src} CTE on. */
    private static void wideEventsTail(Sql s, ResolvedSource src, StreamQuery q, StreamCursor after, int limit, StreamFind find,
                                   List<EntityTypeBuckets> findEntityTypes, boolean withRaw, Instant from, String meta,
                                   String mx, boolean dims, boolean jsonDims, boolean byEntity) {
        s.text("), keyed AS (SELECT topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key,"
                + " kafka_value, headers, message_type, entity_id" + meta + mx + ", ");
        value(s, q.lanesBy());
        s.text(" AS lane, ");
        colour(s, q.colourBy());
        s.text(" AS colour FROM src");
        where(s, src, q.serverFilters(), from, q.to());
        if (find != null) {
            s.text(" AND ");
            find(s, src, find, findEntityTypes, q.from(), q.to());
        }
        s.text(" QUALIFY row_number() OVER (PARTITION BY topic, kafka_partition, kafka_offset, entity_id ORDER BY recorded_at DESC) = 1)");
        s.text(" SELECT topic, kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, epoch_us(recorded_at) AS ra_us, "
                + KEY_TEXT + " AS key_text, message_type, lane, colour, entity_id, left(COALESCE(" + VALUE_TEXT
                + ", base64(kafka_value)), " + StreamLimits.PREVIEW_CHARS + ") AS preview"
                + (withRaw ? ", kafka_value, headers" : dims ? ", headers" : "")
                + (jsonDims ? ", " + VALUE_TEXT + " AS value_text" : "") + meta + mx + " FROM keyed");
        cursor(s, after, byEntity);
        s.text(" ORDER BY kafka_timestamp, topic, kafka_partition, kafka_offset" + (byEntity ? ", entity_id" : "") + " LIMIT ")
         .param("CAST(? AS INTEGER)", limit);
        if (dims) s.text(") page ORDER BY ts_us, topic, kafka_partition, kafka_offset" + (byEntity ? ", entity_id" : ""));
    }

    /** {@code WHERE (ts, topic, partition, offset[, entity_id]) > cursor} over deduplicated rows; nothing without a cursor. */
    private static void cursor(Sql s, StreamCursor after, boolean byEntity) {
        if (after == null) return;
        boolean withEntity = byEntity && after.entityId() != null;
        s.text(" WHERE (epoch_us(kafka_timestamp), topic, kafka_partition, kafka_offset" + (withEntity ? ", entity_id" : "") + ") > (")
         .param("CAST(? AS BIGINT)", after.timestampMicros()).text(", ")
         .param("CAST(? AS VARCHAR)", after.topic()).text(", ")
         .param("CAST(? AS INTEGER)", after.partition()).text(", ")
         .param("CAST(? AS BIGINT)", after.offset());
        if (withEntity) s.text(", ").param("CAST(? AS VARCHAR)", after.entityId());
        s.text(")");
    }

    /**
     * One record's value and headers by {@code (topic, partition, offset)}, read from the source's table and bounded to
     * {@code [from, to)} on {@code kafka_timestamp} so DuckLake can prune files by their statistics. For a topic source,
     * {@code src} must hold only the record's topic.
     */
    public SqlQuery record(ResolvedSource src, String topic, int partition, long offset, Instant from, Instant to) {
        Sql s = sql();
        s.metadataColumn = true;
        s.text("SELECT kafka_value, headers, CAST(metadata AS JSON) AS metadata_json FROM (");
        source(s, src, from, to);
        s.text(") WHERE topic = ").param("CAST(? AS VARCHAR)", topic)
         .text(" AND kafka_partition = ").param("CAST(? AS INTEGER)", partition)
         .text(" AND kafka_offset = ").param("CAST(? AS BIGINT)", offset)
         .text(" ORDER BY recorded_at DESC LIMIT 1");
        return s.build();
    }

    /**
     * The source's first and last {@code kafka_timestamp} as epoch microseconds ({@code from_us}, {@code to_us}),
     * both NULL when it has no rows. Unbounded in time; an entity source still prunes by its bucket.
     */
    public SqlQuery range(ResolvedSource src) {
        Sql s = sql();
        s.text("WITH src AS (");
        source(s, src, null, null);
        s.text(") SELECT epoch_us(min(kafka_timestamp)) AS from_us, epoch_us(max(kafka_timestamp)) AS to_us FROM src");
        return s.build();
    }

    /** The newest {@code sample} values in the window (text, or NULL when not UTF-8 or too large) and their message types. */
    public SqlQuery fieldsSample(ResolvedSource src, Instant from, Instant to, int sample) {
        Sql s = sql();
        s.text("WITH src AS (");
        source(s, src, from, to);
        s.text(") SELECT CASE WHEN octet_length(kafka_value) <= " + StreamLimits.MAX_FIELDS_VALUE_BYTES + " THEN " + VALUE_TEXT
                + " END AS v, message_type FROM src ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset LIMIT ").param("CAST(? AS INTEGER)", sample);
        return s.build();
    }

    /**
     * Top values of {@code dim} in [from, to) by count, then value; hide and only filters apply; an empty prefix means none.
     * Values longer than {@link StreamLimits#MAX_VALUE_CHARS} are left out: no filter chip could carry them.
     */
    public SqlQuery values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters, String prefix, int limit,
                           Instant from, Instant to) {
        return values(src, dim, filters, prefix, limit, from, to, IndexRead.NONE);
    }

    /** {@link #values(ResolvedSource, StreamDimension, List, String, int, Instant, Instant)} reading the index per {@code index}. */
    public SqlQuery values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters, String prefix, int limit,
                           Instant from, Instant to, IndexRead index) {
        Sql s = sql(index);
        s.armFilters = filters;
        s.entityFilters(src, from, to);
        s.generalLanes = lanesFromGeneralEnabled && generalLanes(s, src, filters, dim, null);
        s.text("WITH src AS (");
        source(s, src, from, to);
        s.text("), keyed AS (SELECT ");
        value(s, dim);
        s.text(" AS v FROM src");
        where(s, src, filters, from, to);
        s.text(") SELECT v, count(*) AS n FROM keyed WHERE length(v) <= ").param("CAST(? AS INTEGER)", StreamLimits.MAX_VALUE_CHARS);
        if (prefix != null && !prefix.isEmpty()) s.text(" AND starts_with(v, ").param("CAST(? AS VARCHAR)", prefix).text(")");
        s.text(" GROUP BY v ORDER BY n DESC, v LIMIT ").param("CAST(? AS INTEGER)", limit);
        return s.build();
    }

    /**
     * Header keys of the rows read, by the rows carrying them, then key. Without {@code search} the rows read are the newest
     * {@link StreamLimits#HEADER_KEYS_SAMPLE} of the window in the {@link #fieldsSample} order; with it every row of the
     * window, keeping the keys that contain it case-insensitively and literally (escaped by {@link #escapeLike}, bound).
     * Columns: {@code sampled} (rows read) on every row; {@code header_key}, {@code row_count}, {@code distinct_values}
     * (capped) and {@code sample_values} (sorted, short values only), all NULL on the single row of an empty result.
     */
    public SqlQuery headerKeys(ResolvedSource src, Instant from, Instant to, String search, int limit) {
        Sql s = sql();
        s.text("WITH src AS (");
        source(s, src, from, to);
        s.text("), rows_read AS MATERIALIZED (SELECT row_number() OVER () AS rid, headers FROM (SELECT headers FROM src");
        if (search == null) {
            s.text(" ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset LIMIT ")
             .param("CAST(? AS INTEGER)", StreamLimits.HEADER_KEYS_SAMPLE);
        }
        s.text(")), pairs AS (SELECT rid, struct_extract(h, 'key') AS k, struct_extract(h, 'value') AS v"
                + " FROM (SELECT rid, unnest(headers) AS h FROM rows_read))");
        s.text(", keyed AS (SELECT k, count(DISTINCT rid) AS row_count, least(count(DISTINCT v), "
                + StreamLimits.MAX_HEADER_DISTINCT + ") AS distinct_values,"
                + " list_slice(list_sort(list_distinct(list(CASE WHEN length(v) <= " + StreamLimits.MAX_HEADER_SAMPLE_VALUE_CHARS
                + " THEN v END))), 1, " + StreamLimits.HEADER_SAMPLE_VALUES + ") AS sample_values"
                + " FROM pairs WHERE k IS NOT NULL");
        if (search != null) {
            s.text(" AND k ILIKE '%' || ").param("CAST(? AS VARCHAR)", escapeLike(search)).text(" || '%' ESCAPE '\\'");
        }
        s.text(" GROUP BY k ORDER BY row_count DESC, k LIMIT ").param("CAST(? AS INTEGER)", limit).text(")");
        s.text(" SELECT r.n AS sampled, keyed.k AS header_key, keyed.row_count, keyed.distinct_values, keyed.sample_values"
                + " FROM (SELECT count(*) AS n FROM rows_read) r LEFT JOIN keyed ON TRUE"
                + " ORDER BY keyed.row_count DESC NULLS LAST, keyed.k");
        return s.build();
    }

    /** {@code text} for a LIKE pattern with {@code ESCAPE '\'}: backslash, {@code %} and {@code _} match themselves. */
    static String escapeLike(String text) {
        return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    // ------------------------------------------------------------------ pieces

    /** The row's stamp and entities (event attribution, spec 8.3); NULL for a row without metadata. */
    private static final String ATTRIBUTION_COLUMNS =
            ", CAST(metadata.stamp AS VARCHAR) AS ix_stamp, CAST(metadata.entities AS JSON) AS ix_entities";

    private static final String ROW_COLUMNS =
            "kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key, kafka_value, headers, message_type";

    /** A piece of a select's text: its column head or its base condition. */
    @FunctionalInterface
    private interface Piece {
        void write(Sql s);
    }

    private static void source(Sql s, ResolvedSource src, Instant from, Instant to) {
        if (src.entityType() != null) {
            // every entity of the type, from every topic (entity_only topics included)
            select(s, h -> h.text("SELECT topic, " + ROW_COLUMNS + ", entity_id"), src.entityType().table(),
                    w -> w.text("TRUE"), from, to);
            return;
        }
        if (src.entityLanes() != null) {
            if (s.generalLanes) {
                lanesFromGeneral(s, src, from, to);
                return;
            }
            List<String> topics = src.laneTopics();
            select(s, h -> h.text("SELECT topic, " + ROW_COLUMNS + ", entity_id"), src.entityLanes().table(), w -> {
                w.text("topic IN (");
                for (int i = 0; i < topics.size(); i++) {
                    if (i > 0) w.text(", ");
                    w.param("CAST(? AS VARCHAR)", topics.get(i));
                }
                w.text(")");
            }, from, to);
            return;
        }
        if (src.isEntity()) {
            ResolvedSource.EntityTable e = src.entity();
            select(s, h -> h.text("SELECT topic, " + ROW_COLUMNS + ", entity_id"), e.table(),
                    w -> w.text("bucket = ").param("CAST(? AS INTEGER)", e.bucket())
                          .text(" AND entity_id = ").param("CAST(? AS VARCHAR)", e.id()),
                    from, to);
            return;
        }
        List<ResolvedSource.TopicTable> topics = src.topics();
        for (int i = 0; i < topics.size(); i++) {
            if (i > 0) s.text(" UNION ALL ");
            String topic = topics.get(i).topic();
            select(s, h -> h.text("SELECT ").param("CAST(? AS VARCHAR)", topic)
                            .text(" AS topic, " + ROW_COLUMNS + ", CAST(NULL AS VARCHAR) AS entity_id"),
                    topics.get(i).table(), w -> w.text("TRUE"), from, to, topic);
        }
    }

    /**
     * Entity lanes with {@link Sql#generalLanes} (spec 8.3): arm I reads each source topic's general table, with
     * {@code entity_id} the row's {@code metadata.entities.<type>} (rows without one leave the view, as rows without an
     * entity row do today); arm F reads the entity table as today, restricted to rows whose own stamp is not compatible.
     * A message's general and entity rows carry the same metadata (spec 5.6; erasure and retention scrub both), so each
     * message lands in exactly one arm. Both arms project the columns {@link #select} does; their table is aliased
     * {@code g}.
     */
    private static void lanesFromGeneral(Sql s, ResolvedSource src, Instant from, Instant to) {
        String member = IndexRead.entityMember(src.entityLanes().type());
        for (ResolvedSource.TopicTable t : src.topics()) {
            s.text("SELECT ").param("CAST(? AS VARCHAR)", t.topic())
             .text(" AS topic, " + ROW_COLUMNS + ", CAST(" + member + " AS VARCHAR) AS entity_id");
            extras(s, Boolean.TRUE);
            s.text(" FROM " + t.table() + " g WHERE TRUE");
            window(s, from, to);
            s.text(" AND ");
            armCondition(s, null);
            s.text(" AND " + member + " IS NOT NULL");
            pushdown(s);
            s.text(" UNION ALL ");
        }
        List<String> topics = src.laneTopics();
        s.text("SELECT topic, " + ROW_COLUMNS + ", entity_id");
        extras(s, Boolean.FALSE);
        s.text(" FROM " + src.entityLanes().table() + " g WHERE topic IN (");
        for (int i = 0; i < topics.size(); i++) {
            if (i > 0) s.text(", ");
            s.param("CAST(? AS VARCHAR)", topics.get(i));
        }
        s.text(")");
        window(s, from, to);
        armF(s, null);
    }

    /**
     * One base select of the {@code src} CTE: today's text exactly without an active index read; otherwise arm I
     * (compatible stamp, nothing skipped: substituted dimensions read their members) UNION ALL arm F (every other row,
     * read as today). Both arms project the same columns, so the outer statement reads {@code ix_k} either way.
     */
    private static void select(Sql s, Piece head, String table, Piece where, Instant from, Instant to) {
        select(s, head, table, where, from, to, null);
    }

    /**
     * {@link #select(Sql, Piece, String, Piece, Instant, Instant)}; {@code topic} is a general table's literal topic (null
     * for entity tables): the arms then also apply the entity filters and find=entity on index-read types
     * ({@link #entityArm}). Active arms alias their table {@code g}, which arm F's probes correlate to.
     */
    private static void select(Sql s, Piece head, String table, Piece where, Instant from, Instant to, String topic) {
        if (!s.index.active()) {
            head.write(s);
            extras(s, null);
            s.text(" FROM " + table + " WHERE ");
            where.write(s);
            window(s, from, to);
            s.predicates.baseRestriction(s.arm(), topic);
            matcherPushdown(s);
            return;
        }
        head.write(s);
        extras(s, Boolean.TRUE);
        s.text(" FROM " + table + " g WHERE ");
        where.write(s);
        window(s, from, to);
        s.predicates.baseRestriction(s.arm(), topic);
        s.text(" AND ");
        armCondition(s, topic);
        pushdown(s);
        matcherPushdown(s);
        entityArm(s, true, topic);
        s.text(" UNION ALL ");
        head.write(s);
        extras(s, Boolean.FALSE);
        s.text(" FROM " + table + " g WHERE ");
        where.write(s);
        window(s, from, to);
        s.predicates.baseRestriction(s.arm(), topic);
        // a NULL condition (NULL metadata, NULL stamp) is not arm I, so it is arm F: every row lands in exactly one arm
        armF(s, topic);
        matcherPushdown(s);
        entityArm(s, false, topic);
    }

    /**
     * Entity hide/only filters and find=entity on index-read types, inside one arm of a general table ({@code topic} is
     * its literal topic; entity tables pass null and get nothing here). Arm I reads {@code metadata.entities}; arm F keeps
     * today's probes, correlated to the arm's table alias {@code g} and its literal topic (general tables have no topic
     * column). Arm I answers per copy, from that copy's own {@code metadata.entities}; arm F answers per message, from
     * every copy's entity rows. They differ when the entity rows and the general row's metadata disagree: entity rows
     * removed while the general rows stay (a GDPR entity delete, a shorter entity retention: task C3b scrubs the
     * metadata there), copies of one message routed to different ids (a matcher changed between delivery and
     * redelivery, or offsets reset and re-recorded: accepted), or a partial write (general row committed, entity row
     * quarantined) that leaves an indexed id with no entity row.
     */
    private static void entityArm(Sql s, boolean armI, String topic) {
        if (topic == null || !s.topicSource || s.index.entityTypes().isEmpty()) return;
        for (StreamFilter f : s.armFilters) {
            if (f.mode() != StreamFilter.Mode.HIDE || f.key().kind() != StreamDimension.Kind.ENTITY
                    || !s.entityInArms(f.key().arg())) continue;
            String type = f.key().arg();
            checkEntityType(type);
            s.text(" AND ");
            if (armI) {
                s.text("CAST(" + IndexRead.entityMember(type) + " AS VARCHAR) IS DISTINCT FROM ")
                 .param("CAST(? AS VARCHAR)", f.value());
            } else {
                entityExists(s, s.filterBuckets, type, f.value(), s.filterFrom, s.filterTo, true, "g", topic);
            }
        }
        for (Map.Entry<StreamDimension, List<String>> only : StreamFilter.onlyByKey(s.armFilters).entrySet()) {
            StreamDimension key = only.getKey();
            if (key.kind() != StreamDimension.Kind.ENTITY || !s.entityInArms(key.arg())) continue;
            String type = key.arg();
            checkEntityType(type);
            s.text(" AND (");
            for (int i = 0; i < only.getValue().size(); i++) {
                if (i > 0) s.text(" OR ");
                String id = only.getValue().get(i);
                if (armI && StreamLimits.NONE.equals(id)) {
                    s.text(IndexRead.entityMember(type) + " IS NULL");
                } else if (armI) {
                    s.text("CAST(" + IndexRead.entityMember(type) + " AS VARCHAR) = ").param("CAST(? AS VARCHAR)", id);
                } else if (StreamLimits.NONE.equals(id)) {
                    entityAbsent(s, type, s.filterFrom, s.filterTo, "g", topic);
                } else {
                    entityExists(s, s.filterBuckets, type, id, s.filterFrom, s.filterTo, false, "g", topic);
                }
            }
            s.text(")");
        }
        if (s.armFind != null) {
            String id = s.armFind.value();
            s.text(" AND (");
            if (armI) {
                for (int i = 0; i < s.armFindTypes.size(); i++) {
                    if (i > 0) s.text(" OR ");
                    s.text("CAST(" + IndexRead.entityMember(s.armFindTypes.get(i).type()) + " AS VARCHAR) = ")
                     .param("CAST(? AS VARCHAR)", id);
                }
            } else {
                s.text("(").param("CAST(? AS VARCHAR)", topic).text(", g.kafka_partition, g.kafka_offset) IN (");
                for (int i = 0; i < s.armFindTypes.size(); i++) {
                    if (i > 0) s.text(" UNION ALL ");
                    EntityTypeBuckets t = s.armFindTypes.get(i);
                    s.text("SELECT topic, kafka_partition, kafka_offset FROM lake.main.entity_" + t.type() + " WHERE bucket = ")
                     .param("CAST(? AS INTEGER)", MessageRouter.computeBucket(t.type(), id, t.buckets()))
                     .text(" AND entity_id = ").param("CAST(? AS VARCHAR)", id);
                    window(s, s.findFrom, s.findTo);   // unqualified kafka_timestamp binds to the entity table here
                }
                s.text(")");
            }
            s.text(")");
        }
    }

    /**
     * {@code ix_k} columns (arm I: the member; arm F: the decode expression; none outside arms), the attribution
     * columns of an active read that asks for them, the matcher columns ({@code mx_<type>}, the same in every select,
     * arms or not), then the raw {@code metadata} column when requested.
     */
    private static void extras(Sql s, Boolean armI) {
        if (armI == null && s.attribution) {
            s.text(ATTRIBUTION_COLUMNS);
        } else if (armI != null) {
            int k = 0;
            for (Map.Entry<StreamDimension, String> m : s.index.members().entrySet()) {
                s.text(", ");
                if (armI) s.text("CAST(" + m.getValue() + " AS VARCHAR)");
                else decode(s, m.getKey());
                s.text(" AS ix_" + k++);
            }
            if (s.index.withMetadata()) s.text(ATTRIBUTION_COLUMNS);
        }
        for (Map.Entry<String, List<String>> m : s.index.matchers().entrySet()) {
            s.text(", ");
            matcherValue(s, m.getKey(), m.getValue());
            s.text(" AS " + IndexRead.matcherColumn(m.getKey()));
        }
        s.text(s.metadataColumn());
    }

    /**
     * Spec 8.8: the winning matcher's id as text for rows whose stamp is in S_T, else NULL ({@code (none)}): rows without
     * metadata, under a stamp that doesn't route the type, or with no winner. A NULL literal, reading no metadata, when
     * the dimension can't be served (no stamp routes the type, or a table without VARIANT metadata). No decode fallback:
     * which matcher won for an unindexed row is recorded nowhere.
     */
    private static void matcherValue(Sql s, String type, List<String> stamps) {
        if (stamps.isEmpty()) {
            s.text("CAST(NULL AS VARCHAR)");
            return;
        }
        s.text("CASE WHEN CAST(metadata.stamp AS VARCHAR) IN (");
        for (int i = 0; i < stamps.size(); i++) {
            if (i > 0) s.text(", ");
            s.param("CAST(? AS VARCHAR)", stamps.get(i));
        }
        s.text(") THEN CAST(" + IndexRead.matcherMember(type) + " AS VARCHAR) END");
    }

    /**
     * Only-filters on a served matcher dimension with concrete ids: {@code (TRY_CAST(metadata.matched."<type>" AS BIGINT)
     * = CAST(? AS BIGINT) OR …)} in every base select, so BIGINT statistics can skip row groups (as {@link #typedLong}
     * for long fields). A necessary condition of the outer filter, so it changes no answer: a row the outer test keeps
     * has its stamp in S_T and that very id in the member. Left out for a key holding {@code (none)}, and for ids that
     * aren't a BIGINT's canonical text (they match nothing anyway).
     */
    private static void matcherPushdown(Sql s) {
        if (s.index.matchers().isEmpty()) return;
        for (Map.Entry<StreamDimension, List<String>> only : StreamFilter.onlyByKey(s.armFilters).entrySet()) {
            StreamDimension key = only.getKey();
            if (key.kind() != StreamDimension.Kind.MATCHER || only.getValue().contains(StreamLimits.NONE)) continue;
            List<String> stamps = s.index.matchers().get(key.arg());
            if (stamps == null || stamps.isEmpty()) continue;
            typedLong(s, IndexRead.matcherMember(key.arg()), only.getValue());
        }
    }

    /**
     * Arm I's condition per the instance's {@link IndexArmPredicates} (by default {@code (g.ix_stamp IN (S))} on a general
     * table, {@code (stamp IN (S) AND nothing skipped)} on an entity table); {@link #armF} is its complement. {@code topic}
     * is the scanned general table's literal topic, null for an entity table.
     */
    private static void armCondition(Sql s, String topic) {
        s.predicates.armI(s.arm(), s.index.stamps(), topic);
    }

    /** Arm F's condition with its leading {@code " AND "}: the complement of {@link #armCondition} for {@code topic}. */
    private static void armF(Sql s, String topic) {
        s.predicates.armF(s.arm(), s.index.stamps(), topic);
    }

    /**
     * Arm I only: only-filters on substituted dimensions with concrete values, as {@code CAST(<member> AS VARCHAR) IN (…)},
     * so they reach the Parquet reader whatever the optimizer does. The outer filter still applies (it is the same
     * test there); a {@code (none)} value matches NULL, so a key holding one is left to the outer filter.
     *
     * <p>A {@code long} member also gets {@code (TRY_CAST(<member> AS BIGINT) = CAST(? AS BIGINT) OR …)}, one equality per
     * canonical value ({@code Long.toString(Long.parseLong(v)).equals(v)}): the text test above can't use BIGINT
     * min/max statistics, the equalities can ({@code IN} doesn't prune). It changes no answer: a stored BIGINT's text is
     * canonical, so a non-canonical value never matches the text test and is left out; with none canonical the typed
     * test is omitted (the text test already matches nothing). S holds only stamps whose field has exactly this
     * definition, type included, and arm I excludes skipped rows, so the member is a BIGINT or absent in the rows that
     * survive the stamp test; but SQL doesn't fix the evaluation order, and an entity table can mix types for one name
     * (known gaps), so the cast is a {@code TRY_CAST}: a non-BIGINT member yields NULL instead of a Conversion Error. It
     * prunes the same (verified through JDBC with bound parameters).
     * (DuckDB 2.0.1: with a value outside every row group's range the pair prunes nothing; no worse than text alone.)
     */
    private static void pushdown(Sql s) {
        for (Map.Entry<StreamDimension, List<String>> only : StreamFilter.onlyByKey(s.armFilters).entrySet()) {
            String member = s.index.members().get(only.getKey());
            if (member == null || only.getValue().contains(StreamLimits.NONE)) continue;
            s.text(" AND CAST(" + member + " AS VARCHAR) IN (");
            for (int i = 0; i < only.getValue().size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", only.getValue().get(i));
            }
            s.text(")");
            if (s.index.longMembers().contains(member)) typedLong(s, member, only.getValue());
        }
    }

    private static void typedLong(Sql s, String member, List<String> values) {
        List<Long> canonical = new ArrayList<>();
        for (String v : values) {
            try {
                long n = Long.parseLong(v);
                if (Long.toString(n).equals(v)) canonical.add(n);
            } catch (NumberFormatException e) {
                // not a BIGINT's text: can't match the text test either
            }
        }
        if (canonical.isEmpty()) return;
        s.text(" AND (");
        for (int i = 0; i < canonical.size(); i++) {
            if (i > 0) s.text(" OR ");
            s.text("TRY_CAST(" + member + " AS BIGINT) = ").param("CAST(? AS BIGINT)", canonical.get(i));
        }
        s.text(")");
    }

    /** Arm F's expression for a substituted dimension: exactly what {@link #value} reads without the index. */
    private static void decode(Sql s, StreamDimension d) {
        switch (d.kind()) {
            case KEY -> s.text(KEY_TEXT);
            case HEADER -> s.text("headers_get(headers, ").param("CAST(? AS VARCHAR)", d.arg()).text(")");
            case JSON -> s.text("TRY(json_extract_string(" + VALUE_TEXT + ", ").param("CAST(? AS VARCHAR)", d.arg()).text("))");
            default -> throw new IllegalArgumentException("not an indexed dimension: " + d);
        }
    }

    private static void window(Sql s, Instant from, Instant to) {
        if (from != null) s.text(" AND kafka_timestamp >= make_timestamptz(").param("CAST(? AS BIGINT)", micros(from)).text(")");
        if (to != null) s.text(" AND kafka_timestamp < make_timestamptz(").param("CAST(? AS BIGINT)", micros(to)).text(")");
    }

    /** {@code COALESCE(CAST(<expr> AS VARCHAR), '(none)')}. */
    private static void value(Sql s, StreamDimension d) {
        String column = s.column(d);
        if (column == null) {
            value(s, d, VALUE_TEXT, KEY_TEXT);
            return;
        }
        s.text("COALESCE(CAST(" + column + " AS VARCHAR), '" + StreamLimits.NONE + "')");
    }

    /** {@link #value(Sql, StreamDimension)} with the value and key text read from {@code valueText} and {@code keyText}. */
    private static void value(Sql s, StreamDimension d, String valueText, String keyText) {
        s.text("COALESCE(CAST(");
        switch (d.kind()) {
            case TOPIC -> s.text("topic");
            case PARTITION -> s.text("kafka_partition");
            case MESSAGE_TYPE -> s.text("message_type");
            case KEY -> s.text(keyText);
            case HEADER -> s.text("headers_get(headers, ").param("CAST(? AS VARCHAR)", d.arg()).text(")");
            case JSON -> s.text("TRY(json_extract_string(" + valueText + ", ").param("CAST(? AS VARCHAR)", d.arg()).text("))");
            case ENTITY -> s.text("entity_id");
            case MATCHER -> s.text(s.matcherColumn(d.arg()));
        }
        s.text(" AS VARCHAR), '" + StreamLimits.NONE + "')");
    }

    /**
     * The dim chips judged in SQL: every chip but an entity chip of another type than the rows' own entity table, which
     * the caller judges from the routing rules.
     */
    static List<StreamFilter> sqlDims(ResolvedSource src, List<StreamFilter> dims) {
        return dims.stream().filter(d -> d.key().kind() != StreamDimension.Kind.ENTITY || sameEntityTable(src, d.key().arg())).toList();
    }

    /**
     * {@code NOT (<chip 1 matches> AND ...)} over {@link #sqlDims}, or a NULL BOOLEAN when there are none. A chip matches
     * when the row's value (the filters' {@link #value} expression, so NULL is {@code (none)}) equals it; a JSON chip on a
     * value that is not JSON (or not UTF-8, or NULL) cannot be judged and matches, as in the browser.
     */
    private static void dimmed(Sql s, ResolvedSource src, List<StreamFilter> dims) {
        // over the events page's columns: value_text (the value decoded once), key_text, headers, entity_id, ...
        List<StreamFilter> judged = sqlDims(src, dims);
        if (judged.isEmpty()) {
            s.text("CAST(NULL AS BOOLEAN)");
            return;
        }
        s.text("NOT (");
        for (int i = 0; i < judged.size(); i++) {
            if (i > 0) s.text(" AND ");
            StreamFilter d = judged.get(i);
            boolean json = d.key().kind() == StreamDimension.Kind.JSON;
            s.text(json ? "(CASE WHEN COALESCE(json_valid(value_text), FALSE) THEN " : "(");
            value(s, d.key(), "value_text", "key_text");
            s.text(" = ").param("CAST(? AS VARCHAR)", d.value());
            s.text(json ? " ELSE TRUE END)" : ")");
        }
        s.text(")");
    }

    private static void colour(Sql s, StreamDimension d) {
        if (d == null) s.text("CAST(NULL AS VARCHAR)");
        else value(s, d);
    }

    /**
     * Hide filters drop their value; only filters keep theirs: one key's values OR-ed, keys AND-ed, hide on top.
     * {@code filters} may hold dim filters; they are skipped.
     */
    private static void where(Sql s, ResolvedSource src, List<StreamFilter> filters, Instant from, Instant to) {
        s.text(" WHERE TRUE");
        for (StreamFilter f : filters) {
            if (f.mode() != StreamFilter.Mode.HIDE) continue;
            if (f.key().kind() == StreamDimension.Kind.ENTITY && s.entityInArms(f.key().arg())) continue;   // in the arms
            s.text(" AND ");
            if (f.key().kind() == StreamDimension.Kind.ENTITY) {
                entityHide(s, src, f.key().arg(), f.value(), from, to);
                continue;
            }
            value(s, f.key());
            s.text(" <> ").param("CAST(? AS VARCHAR)", f.value());
        }
        for (Map.Entry<StreamDimension, List<String>> only : StreamFilter.onlyByKey(filters).entrySet()) {
            StreamDimension key = only.getKey();
            if (key.kind() == StreamDimension.Kind.ENTITY && s.entityInArms(key.arg())) continue;          // in the arms
            List<String> values = only.getValue();
            s.text(" AND (");
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) s.text(" OR ");
                if (key.kind() == StreamDimension.Kind.ENTITY) {
                    entityOnly(s, src, key.arg(), values.get(i), from, to);
                } else {
                    value(s, key);   // COALESCE(..., '(none)'): '(none)' matches NULL
                    s.text(" = ").param("CAST(? AS VARCHAR)", values.get(i));
                }
            }
            s.text(")");
        }
    }

    /** Whether the rows already are {@code type}'s entity table (entity lanes, an entity source or an entity type source). */
    static boolean sameEntityTable(ResolvedSource src, String type) {
        return (src.entityLanes() != null && src.entityLanes().type().equals(type))
                || (src.isEntity() && src.entity().type().equals(type))
                || (src.entityType() != null && src.entityType().type().equals(type));
    }

    private static void checkEntityType(String type) {
        if (!StreamLimits.ENTITY_TYPE.matcher(type).matches()) {
            throw new IllegalArgumentException("invalid entity type in a filter: " + type);
        }
    }

    /** {@code x.kafka_timestamp} bounds: prunes the entity table's files to the window. */
    private static void entityWindow(Sql s, Instant from, Instant to) {
        if (from != null) s.text(" AND x.kafka_timestamp >= make_timestamptz(").param("CAST(? AS BIGINT)", micros(from)).text(")");
        if (to != null) s.text(" AND x.kafka_timestamp < make_timestamptz(").param("CAST(? AS BIGINT)", micros(to)).text(")");
    }

    /** {@code [NOT] EXISTS} against {@code type}'s table for entity {@code id}, pruned by the id's bucket. */
    private static void entityExists(Sql s, ResolvedSource src, String type, String id, Instant from, Instant to, boolean negate) {
        entityExists(s, src.filterBuckets(), type, id, from, to, negate, "src", null);
    }

    /**
     * {@code [NOT] EXISTS} for entity {@code id} of {@code type}, pruned by bucket; correlated to {@code corr}'s partition
     * and offset, and to {@code corr.topic} or, when {@code topic} is given (inside an arm), that bound literal.
     */
    private static void entityExists(Sql s, Map<String, Integer> filterBuckets, String type, String id, Instant from,
                                     Instant to, boolean negate, String corr, String topic) {
        Integer buckets = filterBuckets.get(type);
        if (buckets == null) {
            throw new IllegalStateException("no bucket count resolved for filter entity type '" + type + "'");
        }
        s.text((negate ? "NOT EXISTS" : "EXISTS") + " (SELECT 1 FROM lake.main.entity_" + type + " x WHERE x.bucket = ")
         .param("CAST(? AS INTEGER)", MessageRouter.computeBucket(type, id, buckets))
         .text(" AND x.entity_id = ").param("CAST(? AS VARCHAR)", id)
         .text(" AND x.topic = ");
        correlatedTopic(s, corr, topic);
        s.text(" AND x.kafka_partition = " + corr + ".kafka_partition AND x.kafka_offset = " + corr + ".kafka_offset");
        entityWindow(s, from, to);
        s.text(")");
    }

    /** Rows with no row of {@code type} (no id, so no bucket): today's {@code (none)} probe, correlated like {@link #entityExists}. */
    private static void entityAbsent(Sql s, String type, Instant from, Instant to, String corr, String topic) {
        s.text("NOT EXISTS (SELECT 1 FROM lake.main.entity_" + type + " x WHERE x.topic = ");
        correlatedTopic(s, corr, topic);
        s.text(" AND x.kafka_partition = " + corr + ".kafka_partition AND x.kafka_offset = " + corr + ".kafka_offset");
        entityWindow(s, from, to);
        s.text(")");
    }

    /** {@code <corr>.topic} over the CTE; the arm's bound literal topic inside an arm (general tables have no topic column). */
    private static void correlatedTopic(Sql s, String corr, String topic) {
        if (topic == null) s.text(corr + ".topic");
        else s.param("CAST(? AS VARCHAR)", topic);
    }

    /**
     * Rows routed to entity {@code id} of {@code type} are dropped: a plain {@code entity_id} test when the rows are that
     * type's entity table, else a {@code NOT EXISTS} against it, pruned by the id's bucket. Must sit in a query over the
     * {@code src} CTE. {@code type} matched {@link StreamLimits#ENTITY_TYPE}.
     */
    private static void entityHide(Sql s, ResolvedSource src, String type, String id, Instant from, Instant to) {
        checkEntityType(type);
        if (sameEntityTable(src, type)) {
            s.text("entity_id <> ").param("CAST(? AS VARCHAR)", id);
            return;
        }
        entityExists(s, src, type, id, from, to, true);
    }

    /**
     * Only rows routed to entity {@code id} of {@code type} are kept: {@code entity_id = ?} on that type's own table, else an
     * {@code EXISTS} pruned by bucket and bounded by the window. {@code (none)} keeps the rows with no row of the type:
     * none on its own table, else {@code NOT EXISTS} over the window (no id, so no bucket).
     */
    private static void entityOnly(Sql s, ResolvedSource src, String type, String id, Instant from, Instant to) {
        checkEntityType(type);
        boolean same = sameEntityTable(src, type);
        if (StreamLimits.NONE.equals(id)) {
            if (same) {
                s.text("FALSE");
                return;
            }
            entityAbsent(s, type, from, to, "src", null);
            return;
        }
        if (same) {
            s.text("entity_id = ").param("CAST(? AS VARCHAR)", id);
            return;
        }
        entityExists(s, src, type, id, from, to, false);
    }

    private static void find(Sql s, ResolvedSource src, StreamFind find, List<EntityTypeBuckets> entityTypes,
                             Instant from, Instant to) {
        switch (find.kind()) {
            case KEY -> {
                String column = s.column(new StreamDimension(StreamDimension.Kind.KEY, null));
                s.text((column != null ? column : KEY_TEXT) + " = ").param("CAST(? AS VARCHAR)", find.value());
            }
            case TEXT -> s.text("contains(COALESCE(" + VALUE_TEXT + ", ''), ").param("CAST(? AS VARCHAR)", find.value()).text(")");
            case JSON -> {
                String column = s.column(new StreamDimension(StreamDimension.Kind.JSON, find.path()));
                if (column != null) {
                    s.text(column + " = ").param("CAST(? AS VARCHAR)", find.value());
                } else {
                    s.text("TRY(json_extract_string(" + VALUE_TEXT + ", ").param("CAST(? AS VARCHAR)", find.path())
                     .text(")) = ").param("CAST(? AS VARCHAR)", find.value());
                }
            }
            case ENTITY -> {
                if (s.armFind != null) {   // applied in the arms
                    s.text("TRUE");
                    return;
                }
                if (src.isEntity() || src.entityType() != null) {
                    s.text("entity_id = ").param("CAST(? AS VARCHAR)", find.value());
                    return;
                }
                List<EntityTypeBuckets> types = entityTypes.stream().filter(t -> ENTITY_TYPE.matcher(t.type()).matches()).toList();
                if (types.isEmpty()) {
                    s.text("FALSE");
                    return;
                }
                s.text("(topic, kafka_partition, kafka_offset) IN (");
                for (int i = 0; i < types.size(); i++) {
                    if (i > 0) s.text(" UNION ALL ");
                    EntityTypeBuckets t = types.get(i);
                    s.text("SELECT topic, kafka_partition, kafka_offset FROM lake.main.entity_" + t.type() + " WHERE bucket = ")
                     .param("CAST(? AS INTEGER)", MessageRouter.computeBucket(t.type(), find.value(), t.buckets()))
                     .text(" AND entity_id = ").param("CAST(? AS VARCHAR)", find.value());
                    window(s, from, to);
                }
                s.text(")");
            }
        }
    }

    /**
     * Whether {@link #events} selects {@code ix_stamp} and {@code ix_entities}: an index read that asks for them, on a
     * topics source without entity lanes (the only events attributed by the router).
     */
    static boolean selectsAttribution(ResolvedSource src, IndexRead index) {
        return index != null && index.withMetadata() && src.source() instanceof StreamSource.Topics && src.entityLanes() == null;
    }

    /** Whether the source yields one row per (message, entity): entity lanes or an entity type source. */
    static boolean rowPerEntity(ResolvedSource src) {
        return src.entityLanes() != null || src.entityType() != null;
    }

    public static long micros(Instant t) {
        return Math.addExact(Math.multiplyExact(t.getEpochSecond(), 1_000_000L), t.getNano() / 1_000L);
    }

    private Sql sql() {
        return sql(IndexRead.NONE);
    }

    private Sql sql(IndexRead index) {
        Sql s = new Sql(index);
        s.predicates = predicates;
        return s;
    }

    private static String placeholders(int n) {
        return String.join(", ", java.util.Collections.nCopies(n, "?"));
    }

    /** Text and parameters appended together, so their order always agrees. */
    private static final class Sql {
        private final StringBuilder sb = new StringBuilder();
        private final List<Object> params = new ArrayList<>();
        /** The request's index read; {@link IndexRead#NONE} (or one without stamps) keeps every statement as before. */
        final IndexRead index;
        /** The arm conditions and base-scan restriction ({@link StreamSql#predicates}). */
        IndexArmPredicates predicates = IndexArmPredicates.IX_STAMP;
        /** This statement as {@link IndexArmPredicates} writes to it. */
        private final ArmSql arm = new ArmSql() {
            @Override
            public void text(String sql) {
                Sql.this.text(sql);
            }

            @Override
            public void param(String placeholder, Object value) {
                Sql.this.param(placeholder, value);
            }
        };

        /** The statement's hide/only filters: arm I pushes the substituted only-filters into its scan. */
        List<StreamFilter> armFilters = List.of();

        /**
         * Events with {@link IndexRead#withMetadata()}: every source select projects {@code ix_stamp} and
         * {@code ix_entities}, with or without arms.
         */
        boolean attribution;

        /** Project the raw {@code metadata} column from every source select (record lookups read it). */
        boolean metadataColumn;

        /** Entity lanes read the general tables in arm I ({@link #lanesFromGeneral}): density and values only. */
        boolean generalLanes;

        /** A topics source without entity lanes: the only kind whose entity filters and find may move into the arms. */
        boolean topicSource;
        /** The probes' bounds and bucket counts (where() passes the same from/to). */
        Map<String, Integer> filterBuckets = Map.of();
        Instant filterFrom;
        Instant filterTo;
        /** find=entity in the arms (every routed type is index-read), its types and its window. */
        StreamFind armFind;
        List<EntityTypeBuckets> armFindTypes = List.of();
        Instant findFrom;
        Instant findTo;

        /** Records the source kind, the probes' bucket counts and their window, for {@link #entityArm}. */
        void entityFilters(ResolvedSource src, Instant from, Instant to) {
            topicSource = !src.isEntity() && src.entityType() == null && src.entityLanes() == null;
            filterBuckets = src.filterBuckets();
            filterFrom = from;
            filterTo = to;
        }

        /** Entity filters on {@code type} are applied inside the arms (topics sources only). */
        boolean entityInArms(String type) {
            return topicSource && index.active() && index.entityTypes().contains(type);
        }

        Sql(IndexRead index) {
            this.index = index == null ? IndexRead.NONE : index;
        }

        /** {@code ix_k} for a dimension the active index read substitutes, or null (read it as today). */
        String column(StreamDimension d) {
            if (!index.active()) return null;
            int k = 0;
            for (StreamDimension m : index.members().keySet()) {
                if (m.equals(d)) return "ix_" + k;
                k++;
            }
            return null;
        }

        ArmSql arm() {
            return arm;
        }

        String metadataColumn() {
            return metadataColumn ? ", metadata" : "";
        }

        /** {@code mx_<type>} when this request projects the type's matcher column, else a NULL literal ((none)). */
        String matcherColumn(String type) {
            return index.matchers().containsKey(type) ? IndexRead.matcherColumn(type) : "CAST(NULL AS VARCHAR)";
        }

        /** {@code , mx_<a>, mx_<b>…}: the matcher columns, carried through the events statement's selects. */
        String matcherColumns() {
            StringBuilder out = new StringBuilder();
            for (String type : index.matchers().keySet()) out.append(", ").append(IndexRead.matcherColumn(type));
            return out.toString();
        }

        Sql text(String text) {
            sb.append(text);
            return this;
        }

        Sql param(String placeholderSql, Object value) {
            sb.append(placeholderSql);
            params.add(value);
            return this;
        }

        SqlQuery build() {
            return new SqlQuery(sb.toString(), params);
        }
    }
}
