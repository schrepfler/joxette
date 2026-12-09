package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.TopicReplayService;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.function.Function;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Density and events for the stream timeline. */
public class StreamService {
    private static final tools.jackson.databind.json.JsonMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();

    private final StreamCatalog catalog;
    private final StreamQueryExecutor executor;
    private final StreamSql sql;
    private final EntityAttributor attributor;
    private final StreamQueryExecutor lookups;
    private final StreamCatalog lookupCatalog;
    private final IndexReadResolver indexReads;

    public StreamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql, EntityAttributor attributor) {
        this(catalog, executor, sql, attributor, executor);
    }

    /** @param lookups the pool for {@link #record} (its config read too), kept apart from density and events queries */
    public StreamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql, EntityAttributor attributor,
                         StreamQueryExecutor lookups) {
        this(catalog, executor, sql, attributor, lookups, IndexReadResolver.disabled());
    }

    /** @param indexReads resolves each request's metadata index read ({@link IndexReadResolver#disabled()}: never) */
    public StreamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql, EntityAttributor attributor,
                         StreamQueryExecutor lookups, IndexReadResolver indexReads) {
        this.indexReads = indexReads;
        this.catalog = catalog;
        this.executor = executor;
        this.sql = sql;
        this.attributor = attributor;
        this.lookups = lookups;
        this.lookupCatalog = lookups == executor ? catalog : new StreamCatalog(lookups, sql);
    }

    // ------------------------------------------------------------------ fields

    public FieldsResponse fields(StreamQuery q, int sample) {
        if (sample < 1 || sample > StreamLimits.MAX_FIELDS_SAMPLE) {
            throw ValidationException.field("sample", "must be between 1 and " + StreamLimits.MAX_FIELDS_SAMPLE);
        }
        ResolvedSource src = catalog.resolve(q);
        JsonFieldSampler sampler = new JsonFieldSampler();
        boolean[] messageTypes = {false};
        int sampled = executor.query(sql.fieldsSample(src, q.from(), q.to(), sample), rs -> {
            int n = 0;
            while (rs.next()) {
                n++;
                sampler.add(rs.getString("v"));
                if (rs.getString("message_type") != null) messageTypes[0] = true;
            }
            return n;
        });
        List<String> types = src.entityType() != null ? List.of(src.entityType().type())
                : src.isEntity() ? List.of() : catalog.entityTypesForTopics(src.laneTopics());
        Function<StreamDimension, IndexHint> hints = indexReads.hints(src);   // one registry snapshot per request
        List<FieldPath> paths = sampler.result().stream()
                .map(p -> p.withIndexed(hints.apply(new StreamDimension(StreamDimension.Kind.JSON, p.path()))))
                .toList();
        return new FieldsResponse(paths, types, messageTypes[0], sampled);
    }

    // ------------------------------------------------------------------ values

    public ValuesResponse values(StreamSource source, StreamDimension dim, List<StreamFilter> filters, String prefix, int limit,
                                 Instant from, Instant to) {
        if (limit < 1 || limit > StreamLimits.MAX_VALUES) {
            throw ValidationException.field("limit", "must be between 1 and " + StreamLimits.MAX_VALUES);
        }
        if (prefix != null && prefix.length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field("prefix", "longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        if (!(source instanceof StreamSource.Topics)) StreamQuery.requireTopics(dim, "dim");
        // An entity dimension reads its entity table (the catalog checks the routing); any other dimension reads the source.
        StreamDimension lanes = dim.kind() == StreamDimension.Kind.ENTITY ? dim : StreamDimension.TOPIC;
        StreamQuery q = new StreamQuery(source, lanes, null, filters, List.of(), from, to);
        ResolvedSource src = catalog.resolve(q);
        IndexRead ix = indexReads.values(src, dim, q.serverFilters());
        List<ValueCount> out = executor.query(sql.values(src, dim, q.serverFilters(), prefix, limit, from, to, ix), rs -> {
            List<ValueCount> list = new ArrayList<>();
            while (rs.next()) list.add(new ValueCount(rs.getString("v"), rs.getLong("n")));
            return list;
        });
        return new ValuesResponse(out);
    }

    // ------------------------------------------------------------------ matcher names

    /**
     * Spec 8.8: id → name / position for a {@code matcher:<type>} dimension over a topics source: every id the source
     * topics' stamps record for the type. Empty when index reads are off ({@code joxette.index.enabled} and
     * {@code read-enabled} both needed), matching the dimension, which is then {@code (none)} for every row.
     */
    public MatchersResponse matchers(StreamSource source, String type) {
        if (type == null || !StreamLimits.ENTITY_TYPE.matcher(type).matches()) {
            throw ValidationException.field("type", "entity type must match " + StreamLimits.ENTITY_TYPE.pattern());
        }
        if (!(source instanceof StreamSource.Topics)) {
            throw ValidationException.field("topics", "matcher:<type> needs a topics source (topics=...)");
        }
        ResolvedSource src = catalog.resolve(new StreamQuery(source, StreamDimension.TOPIC, null, List.of(), List.of(), null, null));
        List<MatcherLabel> out = indexReads.matcherNames(src.laneTopics(), type).stream().map(MatcherLabel::of).toList();
        return new MatchersResponse(type, out);
    }

    // ------------------------------------------------------------------ header keys

    /**
     * The header keys of {@code q}'s source in its window: the newest {@link StreamLimits#HEADER_KEYS_SAMPLE} rows without
     * {@code search} (null or empty), every row with it. Checked against the config tables like the other reads; runs on
     * the density and events pool.
     */
    public HeaderKeysResponse headerKeys(StreamQuery q, String search, int limit) {
        if (limit < 1 || limit > StreamLimits.MAX_HEADER_KEYS) {
            throw ValidationException.field("limit", "must be between 1 and " + StreamLimits.MAX_HEADER_KEYS);
        }
        String text = search == null || search.isEmpty() ? null : search;
        if (text != null && text.length() > StreamLimits.MAX_HEADER_KEY_QUERY_CHARS) {
            throw ValidationException.field("q", "longer than " + StreamLimits.MAX_HEADER_KEY_QUERY_CHARS + " characters");
        }
        ResolvedSource src = catalog.resolve(q);
        HeaderKeysResponse r = executor.query(sql.headerKeys(src, q.from(), q.to(), text, limit), rs -> {
            long sampled = 0;   // with a search every row of the window is read: may pass an int
            List<HeaderKey> keys = new ArrayList<>();
            while (rs.next()) {
                sampled = rs.getLong("sampled");
                String key = rs.getString("header_key");
                if (key == null) continue;
                long rows = rs.getLong("row_count");
                keys.add(new HeaderKey(key, sampled == 0 ? 0 : (double) rows / sampled, (int) rs.getLong("distinct_values"),
                        strings(rs.getArray("sample_values"))));
            }
            return new HeaderKeysResponse(keys, sampled);
        });
        // hints are attached on the caller's thread after the query (never in the row mapper), from one snapshot per request
        Function<StreamDimension, IndexHint> hints = indexReads.hints(src);
        return new HeaderKeysResponse(r.keys().stream()
                .map(k -> k.withIndexed(hints.apply(new StreamDimension(StreamDimension.Kind.HEADER, k.key()))))
                .toList(), r.sampled());
    }

    private static List<String> strings(java.sql.Array array) throws SQLException {
        if (array == null) return List.of();
        // java.sql.Array.getArray() returns Object[], not String[]
        Object[] values = (Object[]) array.getArray();
        List<String> out = new ArrayList<>(values.length);
        for (Object v : values) if (v != null) out.add(v.toString());
        return out;
    }

    // ------------------------------------------------------------------ density

    static final long MAX_STEP_SECONDS = 366L * 86400;

    private record Row(String lane, String colour, long t, long n, long otherValues) {}

    private static final class Bucket {
        long count;
        final Map<String, Long> byColour = new LinkedHashMap<>();
    }

    public DensityResponse density(StreamQuery q, long stepSeconds) {
        if (stepSeconds < 1) throw ValidationException.field("step", "must be at least 1 second");
        if (stepSeconds > MAX_STEP_SECONDS) throw ValidationException.field("step", "must be at most " + MAX_STEP_SECONDS + " seconds (366 days)");
        Instant from = floor(q.from(), stepSeconds);
        Instant to = ceil(q.to(), stepSeconds);
        long buckets = Math.subtractExact(to.getEpochSecond(), from.getEpochSecond()) / stepSeconds;
        if (buckets > StreamLimits.MAX_BUCKETS) {
            throw ValidationException.field("step", "would return " + buckets + " buckets; at most "
                    + StreamLimits.MAX_BUCKETS + " (use a larger step or a shorter window)");
        }
        ResolvedSource src = catalog.resolve(q);
        IndexRead ix = indexReads.density(src, q);
        List<Row> rows = executor.query(sql.density(src, q, stepSeconds, from, to, ix), rs -> {
            List<Row> out = new ArrayList<>();
            while (rs.next()) {
                out.add(new Row(rs.getString("lane"), rs.getString("colour"), rs.getLong("t"), rs.getLong("n"),
                        rs.getLong("other_values")));
            }
            return out;
        });

        boolean colours = q.colourBy() != null;
        Map<String, TreeMap<Long, Bucket>> lanes = new HashMap<>();
        TreeMap<Long, Bucket> other = new TreeMap<>();
        long otherValues = 0;
        for (Row r : rows) {
            otherValues = r.otherValues();
            TreeMap<Long, Bucket> target = r.lane() == null ? other : lanes.computeIfAbsent(r.lane(), k -> new TreeMap<>());
            Bucket b = target.computeIfAbsent(r.t(), k -> new Bucket());
            b.count += r.n();
            if (colours) b.byColour.merge(r.colour() == null ? StreamLimits.NONE : r.colour(), r.n(), Long::sum);
        }

        Set<String> pinned = new LinkedHashSet<>(q.pinned());
        List<DensityLane> result = new ArrayList<>();
        for (Map.Entry<String, TreeMap<Long, Bucket>> e : lanes.entrySet()) {
            List<DensityBucket> list = toBuckets(e.getValue());
            result.add(new DensityLane(e.getKey(), list.stream().mapToLong(DensityBucket::count).sum(),
                    pinned.contains(e.getKey()), list));
        }
        for (String p : pinned) {
            if (!lanes.containsKey(p)) result.add(new DensityLane(p, 0, true, List.of()));
        }
        List<String> pinOrder = new ArrayList<>(pinned);
        result.sort(Comparator
                .comparing((DensityLane l) -> l.pinned() ? pinOrder.indexOf(l.lane()) : Integer.MAX_VALUE)
                .thenComparing(DensityLane::total, Comparator.reverseOrder())
                .thenComparing(DensityLane::lane));

        OtherLane otherLane = otherValues == 0 ? null : new OtherLane(
                other.values().stream().mapToLong(b -> b.count).sum(), otherValues, toBuckets(other));
        Long unattributed = src.entityLanes() == null ? null
                : executor.query(sql.unattributed(src, from, to, ix), rs -> rs.next() ? rs.getLong("n") : 0L);
        return new DensityResponse(from, to, stepSeconds, q.lanesBy().wire(),
                q.colourBy() == null ? null : q.colourBy().wire(), result, otherLane, unattributed);
    }

    private static List<DensityBucket> toBuckets(TreeMap<Long, Bucket> buckets) {
        List<DensityBucket> out = new ArrayList<>(buckets.size());
        buckets.forEach((t, b) -> out.add(new DensityBucket(t, b.count, Map.copyOf(b.byColour))));
        return out;
    }

    public static Instant floor(Instant t, long stepSeconds) {
        return Instant.ofEpochSecond(Math.multiplyExact(Math.floorDiv(t.getEpochSecond(), stepSeconds), stepSeconds));
    }

    public static Instant ceil(Instant t, long stepSeconds) {
        Instant floored = floor(t, stepSeconds);
        return floored.equals(t) ? t : floored.plusSeconds(stepSeconds);
    }

    // ------------------------------------------------------------------ events

    public StreamEventPage events(StreamQuery q, int limit, String cursor, StreamFind find) {
        if (limit < 1 || limit > StreamLimits.MAX_EVENTS_PER_PAGE) {
            throw ValidationException.field("limit", "must be between 1 and " + StreamLimits.MAX_EVENTS_PER_PAGE);
        }
        StreamCursor after = cursor == null || cursor.isBlank() ? null : StreamCursor.decode(cursor);
        ResolvedSource src = catalog.resolve(q);
        // Only topic sources need attribution, only when some entity type routes their topics, and not when
        // entity lanes already give each row its entity.
        List<StreamSql.EntityTypeBuckets> routed = src.isEntity() || src.entityType() != null ? List.of()
                : catalog.entityTypeBucketsForTopics(src.laneTopics());
        boolean attribute = !routed.isEmpty() && src.entityLanes() == null;
        // dim chips on an entity type other than the rows' own table are judged from the routing rules, like attribution
        List<StreamFilter> routedDims = q.dims().stream().filter(d -> !StreamSql.sqlDims(src, List.of(d)).contains(d)).toList();
        List<StreamSql.EntityTypeBuckets> findTypes = find != null && find.kind() == StreamFind.Kind.ENTITY ? routed : List.of();
        IndexRead ix = indexReads.events(src, q, find, routed);
        // resolved here, on the request's thread: the row mapper only looks stamps up
        IndexReadResolver.Attribution attribution = StreamSql.selectsAttribution(src, ix)
                ? indexReads.attribution(src.laneTopics()) : IndexReadResolver.Attribution.NONE;
        record Fetched(StreamEvent event, long timestampMicros) {}
        // rows without a known stamp still need the raw columns for the attributor
        boolean withRaw = attribute || !routedDims.isEmpty();
        List<Fetched> rows = executor.query(sql.events(src, q, after, limit + 1, find, findTypes, withRaw, ix), rs -> {
            List<Fetched> out = new ArrayList<>();
            while (rs.next()) out.add(new Fetched(toEvent(rs, src, attribute, q, routedDims, ix, attribution), rs.getLong("ts_us")));
            return out;
        });
        boolean hasMore = rows.size() > limit;
        List<Fetched> page = hasMore ? rows.subList(0, limit) : rows;
        String next = null;
        if (hasMore) {
            Fetched last = page.get(page.size() - 1);
            // with entity lanes or an entity type source one message has a row per entity: the entity id completes the position
            String entityId = StreamSql.rowPerEntity(src) ? last.event().entity().id() : null;
            next = new StreamCursor(last.timestampMicros(), last.event().topic(), last.event().partition(),
                    last.event().offset(), entityId).encode();
        }
        return new StreamEventPage(page.stream().map(Fetched::event).toList(), next, hasMore);
    }

    // ------------------------------------------------------------------ range

    /**
     * The first and last Kafka timestamps of {@code source} (null/null when it has no rows), for the timeline's Fit.
     * Checked against the config tables like the other reads; runs on the density and events pool.
     */
    public StreamRange range(StreamSource source) {
        ResolvedSource src = catalog.resolve(new StreamQuery(source, StreamDimension.TOPIC, null, List.of(), List.of(), null, null));
        return executor.query(sql.range(src), rs -> {
            if (!rs.next()) return new StreamRange(null, null);
            long from = rs.getLong("from_us");
            Instant first = rs.wasNull() ? null : fromMicros(from);
            long to = rs.getLong("to_us");
            Instant last = rs.wasNull() ? null : fromMicros(to);
            return new StreamRange(first, last);
        });
    }

    // ------------------------------------------------------------------ record

    /** Margin around the event's Kafka timestamp for {@link #record}; it only has to let DuckLake prune files. */
    static final java.time.Duration RECORD_MARGIN = java.time.Duration.ofSeconds(1);

    /**
     * The full value and headers of one event of {@code source}, looked up by its position and Kafka timestamp
     * ({@code at}). Runs on its own pool of duplicate connections, so it waits neither behind the recorder's writes
     * nor behind density and events queries.
     *
     * @throws ResourceNotFoundException when no such record is within a second of {@code at}
     */
    public StreamRecord record(StreamSource source, String topic, int partition, long offset, Instant at) {
        if (topic == null || topic.isBlank()) throw ValidationException.field("topic", "is required");
        if (partition < 0) throw ValidationException.field("partition", "must be >= 0");
        if (offset < 0) throw ValidationException.field("offset", "must be >= 0");
        if (at == null) throw ValidationException.field("at", "is required");
        ResolvedSource src = lookupCatalog.resolve(new StreamQuery(source, StreamDimension.TOPIC, null, List.of(), List.of(), null, null));
        if (src.source() instanceof StreamSource.Topics) {
            ResolvedSource.TopicTable table = src.topics().stream().filter(t -> t.topic().equals(topic)).findFirst()
                    .orElseThrow(() -> ValidationException.field("topic", "must be one of the source topics"));
            src = new ResolvedSource(src.source(), List.of(table), null, src.paused());
        }
        StreamRecord found = lookups.query(sql.record(src, topic, partition, offset, at.minus(RECORD_MARGIN), at.plus(RECORD_MARGIN)), rs -> {
            if (!rs.next()) return null;
            byte[] value = rs.getBytes("kafka_value");
            String metadata = rs.getString("metadata_json");
            @SuppressWarnings("unchecked")
            Map<String, Object> parsed = metadata == null ? null : (Map<String, Object>) JSON.readValue(metadata, Map.class);
            return new StreamRecord(value == null ? null : Base64.getUrlEncoder().withoutPadding().encodeToString(value),
                    TopicReplayService.mapHeaders(rs.getObject("headers")), parsed);
        });
        if (found == null) {
            throw new ResourceNotFoundException("No record " + topic + "/" + partition + "/" + offset + " near " + at);
        }
        return found;
    }

    private StreamEvent toEvent(ResultSet rs, ResolvedSource src, boolean attribute, StreamQuery q, List<StreamFilter> routedDims,
                                IndexRead ix, IndexReadResolver.Attribution attribution) throws SQLException {
        String topic = rs.getString("topic");
        int partition = rs.getInt("kafka_partition");
        long offset = rs.getLong("kafka_offset");
        Instant timestamp = fromMicros(rs.getLong("ts_us"));
        String key = rs.getString("key_text");
        // the row's ingest-time routes when its stamp is known (spec 8.3); null: ask the router, as today
        Map<String, String> indexed = StreamSql.selectsAttribution(src, ix) ? indexedRoutes(rs, attribution) : null;
        Boolean dimmed = null;
        if (!q.dims().isEmpty()) {
            dimmed = rs.getBoolean("dimmed");   // NULL (no chip judged in SQL) reads as false
            if (!dimmed && !routedDims.isEmpty()) {
                dimmed = indexed != null ? missesRoutedDim(indexed, routedDims)
                        : missesRoutedDim(rs, topic, partition, offset, timestamp, key, routedDims);
            }
        }
        StreamEntityRef entity;
        if (src.isEntity()) {
            entity = new StreamEntityRef(src.entity().type(), rs.getString("entity_id"));
        } else if (src.entityType() != null) {
            entity = new StreamEntityRef(src.entityType().type(), rs.getString("entity_id"));
        } else if (src.entityLanes() != null) {
            entity = new StreamEntityRef(src.entityLanes().type(), rs.getString("entity_id"));
        } else if (!attribute) {
            entity = null;
        } else if (indexed != null) {
            // the first type with an id in type order: the router's order (TopicIndexPlan sorts entity rules by type)
            entity = indexed.entrySet().stream().findFirst().map(e -> new StreamEntityRef(e.getKey(), e.getValue())).orElse(null);
        } else {
            List<CassetteRecord.Header> headers;
            try {
                headers = TopicReplayService.mapHeaders(rs.getObject("headers"));
            } catch (SQLException | RuntimeException e) {
                headers = List.of();
            }
            entity = attributor.attribute(topic, partition, offset, timestamp, key, rs.getBytes("kafka_value"), headers);
        }
        return new StreamEvent(topic, partition, offset, timestamp, fromMicros(rs.getLong("ra_us")), key,
                rs.getString("message_type"), rs.getString("lane"), rs.getString("colour"), entity, rs.getString("preview"), dimmed);
    }

    /**
     * The row's ingest-time routes by type (sorted), from {@code metadata.entities}; null, so the router decides as today,
     * when the row has no metadata or its stamp is unknown (scrubbed, pre-index, another node's newer stamp), or when its
     * stamp doesn't route exactly the entity types the live router routes for its topic today (spec 8.3: metadata answers
     * a type only when the stamp includes it; a row from before a type was mapped, or after one was unmapped or a config
     * reverted, is judged whole by the router so the first type and every dim chip agree with it).
     */
    private static Map<String, String> indexedRoutes(ResultSet rs, IndexReadResolver.Attribution attribution)
            throws SQLException {
        Set<String> types = attribution.types(rs.getString("ix_stamp"));
        if (types == null) return null;
        Map<String, String> ids = MetadataJson.entities(rs.getString("ix_entities"));
        Map<String, String> out = new TreeMap<>();
        for (String type : types) {
            String id = ids.get(type);
            if (id != null) out.put(type, id);
        }
        return out;
    }

    private static boolean missesRoutedDim(Map<String, String> byType, List<StreamFilter> routedDims) {
        for (StreamFilter d : routedDims) {
            if (!byType.getOrDefault(d.key().arg(), StreamLimits.NONE).equals(d.value())) return true;
        }
        return false;
    }

    /**
     * Whether the row misses an entity dim chip of a type other than its own table's, by the recorder's routing rules (as
     * attribution and live follow read them). Without an attributor the chips cannot be judged and match.
     */
    private boolean missesRoutedDim(ResultSet rs, String topic, int partition, long offset, Instant timestamp, String key,
                                    List<StreamFilter> routedDims) throws SQLException {
        if (attributor == null) return false;
        List<CassetteRecord.Header> headers;
        try {
            headers = TopicReplayService.mapHeaders(rs.getObject("headers"));
        } catch (SQLException | RuntimeException e) {
            headers = List.of();
        }
        Map<String, String> byType = new HashMap<>();
        for (StreamEntityRef ref : attributor.attributeAll(topic, partition, offset, timestamp, key, rs.getBytes("kafka_value"), headers)) {
            byType.putIfAbsent(ref.type(), ref.id());
        }
        for (StreamFilter d : routedDims) {
            if (!byType.getOrDefault(d.key().arg(), StreamLimits.NONE).equals(d.value())) return true;
        }
        return false;
    }

    static Instant fromMicros(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
    }
}
