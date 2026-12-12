package com.joxette.bench.query;

import com.joxette.bench.lake.BenchRouting;
import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.lake.Layout;
import com.joxette.bench.query.BenchCase.FilterKind;
import com.joxette.bench.query.BenchCase.QueryKind;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.timeline.IndexArmPredicates;
import com.joxette.timeline.IndexRead;
import com.joxette.timeline.IndexReadResolver;
import com.joxette.timeline.ResolvedSource;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamCursor;
import com.joxette.timeline.StreamDimension;
import com.joxette.timeline.StreamFilter;
import com.joxette.timeline.StreamQuery;
import com.joxette.timeline.StreamService;
import com.joxette.timeline.StreamSql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A case's statement, built by production {@link StreamSql} with the parameters the timeline service passes (spec 6.2):
 *
 * <ul>
 *   <li><b>Source:</b> the lake's topic ({@link ResolvedSource#ofTopics}), lanes by partition (a single-topic source's
 *       default); entity filters carry the {@code fixture} bucket count, as {@code StreamCatalog} adds it.</li>
 *   <li><b>density:</b> the step the UI picks for the window at {@value #WIDTH_PX} px ({@link #densityStep}), the window
 *       aligned to it as {@code StreamService.density} does. One statement over the whole window; the UI would fetch it
 *       in chunks of 500 buckets, which every window here fits in.</li>
 *   <li><b>values:</b> top {@value #VALUES_LIMIT} of the indexed string field, no prefix.</li>
 *   <li><b>events:</b> a page of {@value #EVENTS_PAGE} (the statement asks for one more, as the service does), raw columns
 *       selected (the topic routes {@code fixture}, so the service attributes), no find; the next page after
 *       {@link #nextCursor}. Each row is then attributed as the service does ({@link EventAttribution}), inside the
 *       measured run.</li>
 *   <li><b>Index read:</b> none for L0 and L3. L1 keeps the pre-change routing, built by hand as
 *       {@code MetadataIndexReadExactnessTest} did (production no longer offers it): every kind arms, S = the lake's
 *       stamps; members = the statement's json dimensions that are indexed fields (the values dimension, the filter key);
 *       long members for the long field; entity types {@code [fixture]} with an entity filter (read through
 *       {@code metadata.entities}); attribution columns for events. L2 and L2P ask production's
 *       {@link IndexReadResolver} (reads on, over the lake's {@link BuiltLake#registry()} snapshot): only density and
 *       values arm, entity filters stay entity-table probes, events never arm.</li>
 *   <li><b>Arms:</b> L1 {@link IndexArmPredicates#METADATA}; L2 and L2P production's {@code new StreamSql()}
 *       ({@link IndexArmPredicates#IX_STAMP}), checked to have produced {@code ix_stamp} arms ({@link #checkIxStampArms});
 *       L3's {@code only} filters a {@link LookupRestriction} read when the statement runs ({@link BenchQuery}).
 *       Every source here is a topic source, so L2's arms are always on the general table.</li>
 * </ul>
 */
public final class QueryFactory {

    public static final int EVENTS_PAGE = 2000;
    public static final int VALUES_LIMIT = 50;
    public static final int WIDTH_PX = 1200;
    /** The UI's step ladder ({@code ui/src/components/stream/streamLayout.ts} STEP_LADDER_S), in seconds. */
    static final long[] STEP_LADDER_S = {1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400};
    /** The UI draws one density bar every {@code BIN_PX} pixels. */
    static final int BIN_PX = 4;

    /** The UI's {@code chooseStreamStep(span, WIDTH_PX)}: about one bucket every 4 px, rounded up to the ladder. */
    public static long densityStep(Duration span) {
        double wanted = span.toMillis() / 1000.0 / Math.max(1, WIDTH_PX / BIN_PX);
        for (long s : STEP_LADDER_S) if (s >= wanted) return s;
        return STEP_LADDER_S[STEP_LADDER_S.length - 1];
    }

    /** {@code c}'s statement; {@link QueryKind#EVENTS_NEXT} needs {@link #build(BenchCase, BuiltLake, Map, StreamCursor)}. */
    public BenchQuery build(BenchCase c, BuiltLake lake, Map<FilterKind, String> values) {
        if (c.kind() == QueryKind.EVENTS_NEXT) throw new IllegalArgumentException("EVENTS_NEXT needs the first page's cursor");
        return build(c, lake, values, null);
    }

    /**
     * @param values the picked value per {@link FilterKind#valueKind()} ({@link ValuePicker})
     * @param after  for {@link QueryKind#EVENTS_NEXT}: the cursor after the first page ({@link #nextCursor}); else null
     */
    public BenchQuery build(BenchCase c, BuiltLake lake, Map<FilterKind, String> values, StreamCursor after) {
        if (!lake.serves(c.layout())) throw new IllegalArgumentException(lake.layout() + " lake does not serve " + c.layout());
        if ((c.kind() == QueryKind.EVENTS_NEXT) != (after != null)) {
            throw new IllegalArgumentException("a cursor is for EVENTS_NEXT only: " + c.kind());
        }
        Fields fields = Fields.of(lake.plan());
        Optional<StreamFilter> filter = filter(c.filter(), values, fields);
        Instant from = c.window().from(lake.newest());
        Instant to = c.window().to(lake.newest());
        boolean[] fromIndex = {false};
        BenchQuery built = switch (c.layout()) {
            case L0 -> BenchQuery.of(statement(c, lake, filter, fields, from, to, after, new StreamSql(), Routing.NONE));
            case L1 -> {
                IndexRead ix = indexRead(c, lake, filter, fields);
                fromIndex[0] = ix.withMetadata();
                yield BenchQuery.of(statement(c, lake, filter, fields, from, to, after,
                        new StreamSql().withArmPredicates(IndexArmPredicates.METADATA), Routing.preChange(ix)));
            }
            case L2, L2P -> {
                IndexRead[] used = new IndexRead[1];
                SqlQuery q = statement(c, lake, filter, fields, from, to, after, new StreamSql(),
                        Routing.recording(Routing.production(lake), used));
                fromIndex[0] = used[0].withMetadata();
                yield BenchQuery.of(checkIxStampArms(q, used[0]));
            }
            case L3 -> {
                if (filter.isEmpty() || filter.get().mode() != StreamFilter.Mode.ONLY) {
                    yield BenchQuery.of(statement(c, lake, filter, fields, from, to, after, new StreamSql(), Routing.NONE));
                }
                StreamFilter f = filter.get();
                LookupRestriction.Request request = new LookupRestriction.Request(lake.topic(), f.key().wire(), f.value(),
                        from, to);
                Optional<StreamFilter> fixed = filter;
                yield BenchQuery.withLookup(request, r -> statement(c, lake, fixed, fields, from, to, after,
                        new StreamSql().withArmPredicates(r), Routing.NONE));
            }
            case L4 -> throw new UnsupportedOperationException("L4 is probed, not measured here");
        };
        // events: production attributes every page row after the statement (StreamService.toEvent); measured with it
        boolean events = c.kind() == QueryKind.EVENTS_FIRST || c.kind() == QueryKind.EVENTS_NEXT;
        return events ? built.withAttribution(new EventAttribution(lake, fromIndex[0])) : built;
    }

    static final String IX_STAMP_ARM_I = "(g.ix_stamp IN (";
    static final String IX_STAMP_ARM_F = " AND (g.ix_stamp NOT IN (";

    /**
     * L2's statement must read the flat stamp: with an active index read both arms must be
     * {@link IndexArmPredicates#IX_STAMP}'s. It falls back to METADATA's arms when {@code StreamSql} passes no topic (an
     * entity table); if a topic source ever lost its topic, L2 would silently measure L1 under the L2 label with matching
     * answers. This makes it fail instead.
     */
    static SqlQuery checkIxStampArms(SqlQuery q, IndexRead ix) {
        if (ix.active() && (!q.sql().contains(IX_STAMP_ARM_I) || !q.sql().contains(IX_STAMP_ARM_F)
                || q.sql().contains("metadata.skipped IS NULL"))) {
            throw new IllegalStateException("an L2 statement with an active index read does not read ix_stamp in both arms"
                    + " (StreamSql no longer passes the general table's topic to the arms?): " + q.sql());
        }
        return q;
    }

    /**
     * The cursor after the first page, from the {@link QueryKind#EVENTS_FIRST} statement's rows (it asks for one row
     * more than a page): the page's last row's position, or empty when there is no second page.
     */
    public static Optional<StreamCursor> nextCursor(ResultSet firstPage) throws SQLException {
        int n = 0;
        StreamCursor last = null;
        while (firstPage.next()) {
            n++;
            if (n == EVENTS_PAGE) {
                last = new StreamCursor(firstPage.getLong("ts_us"), firstPage.getString("topic"),
                        firstPage.getInt("kafka_partition"), firstPage.getLong("kafka_offset"));
            }
        }
        return n > EVENTS_PAGE ? Optional.of(last) : Optional.empty();
    }

    /**
     * The cursor after {@code c}'s first page on {@code conn} (any lake serving the data; the L0 statement, unmeasured):
     * setup for {@link QueryKind#EVENTS_NEXT}.
     */
    public Optional<StreamCursor> cursorAfterFirstPage(Connection conn, BenchCase c, BuiltLake lake,
                                                       Map<FilterKind, String> values) throws SQLException {
        BenchCase first = c.withKind(QueryKind.EVENTS_FIRST).withLayout(Layout.L0);
        Fields fields = Fields.of(lake.plan());
        SqlQuery q = statement(first, lake, filter(c.filter(), values, fields), fields, c.window().from(lake.newest()),
                c.window().to(lake.newest()), null, new StreamSql(), Routing.NONE);
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return nextCursor(rs);
            }
        }
    }

    // ---- routing ----

    /** Which {@link IndexRead} each statement gets, from the arguments the timeline service passes the resolver. */
    interface Routing {
        IndexRead density(ResolvedSource src, StreamQuery q);

        IndexRead values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters);

        IndexRead events(ResolvedSource src, StreamQuery q, List<StreamSql.EntityTypeBuckets> routed);

        /** Reads off: every statement decodes. */
        Routing NONE = fixed(IndexRead.NONE);

        /** L1: the hand-built pre-change read, whatever the kind. */
        static Routing preChange(IndexRead ix) {
            return fixed(ix);
        }

        private static Routing fixed(IndexRead ix) {
            return new Routing() {
                public IndexRead density(ResolvedSource src, StreamQuery q) { return ix; }
                public IndexRead values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters) { return ix; }
                public IndexRead events(ResolvedSource src, StreamQuery q, List<StreamSql.EntityTypeBuckets> routed) { return ix; }
            };
        }

        /**
         * L2: production's {@link IndexReadResolver} with reads on, over the lake's registry snapshot; the live router
         * routes the plan's entity types for the lake's topic (event attribution).
         */
        static Routing production(BuiltLake lake) {
            Set<String> types = Set.copyOf(lake.plan().entityTypes());
            IndexReadResolver r = new IndexReadResolver(new StampRegistry(lake::registry), () -> true,
                    topic -> topic.equals(lake.topic()) ? types : null);
            return new Routing() {
                public IndexRead density(ResolvedSource src, StreamQuery q) { return r.density(src, q); }
                public IndexRead values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters) {
                    return r.values(src, dim, filters);
                }
                public IndexRead events(ResolvedSource src, StreamQuery q, List<StreamSql.EntityTypeBuckets> routed) {
                    return r.events(src, q, null, routed);
                }
            };
        }

        /** {@code inner}, remembering the read it handed out in {@code used[0]}. */
        static Routing recording(Routing inner, IndexRead[] used) {
            return new Routing() {
                public IndexRead density(ResolvedSource src, StreamQuery q) { return used[0] = inner.density(src, q); }
                public IndexRead values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters) {
                    return used[0] = inner.values(src, dim, filters);
                }
                public IndexRead events(ResolvedSource src, StreamQuery q, List<StreamSql.EntityTypeBuckets> routed) {
                    return used[0] = inner.events(src, q, routed);
                }
            };
        }
    }

    /** The {@link IndexRead} production's resolver gives {@code c} on {@code lake} (L2's), for tests. */
    public IndexRead productionRead(BenchCase c, BuiltLake lake, Map<FilterKind, String> values) {
        Fields fields = Fields.of(lake.plan());
        IndexRead[] used = new IndexRead[1];
        statement(c.kind() == QueryKind.EVENTS_NEXT ? c.withKind(QueryKind.EVENTS_FIRST) : c, lake,
                filter(c.filter(), values, fields), fields, c.window().from(lake.newest()), c.window().to(lake.newest()),
                null, new StreamSql(), Routing.recording(Routing.production(lake), used));
        return used[0];
    }

    // ---- statements ----

    private static SqlQuery statement(BenchCase c, BuiltLake lake, Optional<StreamFilter> filter, Fields fields,
                                      Instant from, Instant to, StreamCursor after, StreamSql sql, Routing routing) {
        String topic = lake.topic();
        List<StreamFilter> filters = filter.map(List::of).orElse(List.of());
        String[] raw = filter.map(f -> new String[] {wire(f)}).orElse(new String[0]);
        ResolvedSource src = source(topic, filter);
        return switch (c.kind()) {
            case DENSITY -> {
                long step = densityStep(c.window().span());
                StreamQuery q = StreamQuery.of(topic, null, null, null, null, raw, null, from, to);
                yield sql.density(src, q, step, StreamService.floor(from, step), StreamService.ceil(to, step),
                        routing.density(src, q));
            }
            case VALUES -> sql.values(src, fields.stringDim(), filters, null, VALUES_LIMIT, from, to,
                    routing.values(src, fields.stringDim(), filters));
            case EVENTS_FIRST, EVENTS_NEXT -> {
                StreamQuery q = StreamQuery.of(topic, null, null, null, null, raw, null, from, to);
                List<StreamSql.EntityTypeBuckets> routed = routed(lake.plan());
                yield sql.events(src, q, after, EVENTS_PAGE + 1, null, routed, true, routing.events(src, q, routed));
            }
        };
    }

    private static ResolvedSource source(String topic, Optional<StreamFilter> filter) {
        ResolvedSource src = ResolvedSource.ofTopics(List.of(topic), Map.of(topic, false));
        if (filter.isPresent() && filter.get().key().kind() == StreamDimension.Kind.ENTITY) {
            src = src.withFilterBuckets(Map.of(filter.get().key().arg(), BenchRouting.ENTITY_BUCKETS));
        }
        return src;
    }

    private static List<StreamSql.EntityTypeBuckets> routed(TopicIndexPlan plan) {
        return plan.entityTypes().stream().map(t -> new StreamSql.EntityTypeBuckets(t, BenchRouting.ENTITY_BUCKETS)).toList();
    }

    private static IndexRead indexRead(BenchCase c, BuiltLake lake, Optional<StreamFilter> filter, Fields fields) {
        Map<StreamDimension, String> members = new LinkedHashMap<>();
        List<StreamDimension> dims = new ArrayList<>();
        if (c.kind() == QueryKind.VALUES) dims.add(fields.stringDim());
        filter.ifPresent(f -> dims.add(f.key()));
        for (StreamDimension d : dims) {
            IndexedFieldConfig f = fields.byDimension().get(d);
            if (f != null) members.putIfAbsent(d, IndexRead.fieldMember(f.name()));
        }
        Set<String> longMembers = fields.longField() == null || !members.containsKey(fields.longDim())
                ? Set.of() : Set.of(IndexRead.fieldMember(fields.longField().name()));
        List<String> entityTypes = filter.filter(f -> f.key().kind() == StreamDimension.Kind.ENTITY)
                .map(f -> List.of(f.key().arg())).orElse(List.of());
        boolean events = c.kind() == QueryKind.EVENTS_FIRST || c.kind() == QueryKind.EVENTS_NEXT;
        return new IndexRead(lake.stamps(), members, entityTypes, false, events && !lake.plan().entityTypes().isEmpty(),
                longMembers);
    }

    private static Optional<StreamFilter> filter(FilterKind kind, Map<FilterKind, String> values, Fields fields) {
        if (kind == FilterKind.NONE) return Optional.empty();
        String value = values.get(kind.valueKind());
        if (value == null) throw new IllegalArgumentException("no value picked for " + kind.valueKind());
        String key = switch (kind) {
            case ONLY_ENTITY -> "entity:" + fields.entityType();
            case ONLY_STRING, HIDE_STRING -> fields.stringDim().wire();
            case ONLY_LONG -> fields.longDim().wire();
            case NONE -> throw new AssertionError();
        };
        return Optional.of(StreamFilter.parse((kind == FilterKind.HIDE_STRING ? "hide:" : "only:") + key + ":" + value));
    }

    private static String wire(StreamFilter f) {
        return f.mode().name().toLowerCase(java.util.Locale.ROOT) + ":" + f.key().wire() + ":" + f.value();
    }

    /** The plan's indexed string and long fields and its entity type, as timeline dimensions. */
    record Fields(String entityType, IndexedFieldConfig stringField, IndexedFieldConfig longField,
                  Map<StreamDimension, IndexedFieldConfig> byDimension) {

        static Fields of(TopicIndexPlan plan) {
            IndexedFieldConfig s = null;
            IndexedFieldConfig l = null;
            Map<StreamDimension, IndexedFieldConfig> by = new LinkedHashMap<>();
            for (IndexedFieldConfig f : plan.fields()) {
                if (f.type() == IndexedFieldType.STRING && s == null) s = f;
                if (f.type() == IndexedFieldType.LONG && l == null) l = f;
                by.put(dimension(f), f);
            }
            if (s == null || l == null || plan.entityTypes().isEmpty()) {
                throw new IllegalStateException("the plan needs a string field, a long field and an entity type: " + plan);
            }
            return new Fields(plan.entityTypes().getFirst(), s, l, by);
        }

        StreamDimension stringDim() {
            return dimension(stringField);
        }

        StreamDimension longDim() {
            return dimension(longField);
        }

        private static StreamDimension dimension(IndexedFieldConfig f) {
            return StreamDimension.lane("json:" + f.expression(), "dim");
        }
    }
}
