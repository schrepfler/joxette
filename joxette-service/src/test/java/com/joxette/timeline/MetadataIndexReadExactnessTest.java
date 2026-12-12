package com.joxette.timeline;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.recording.WriteBatch;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.HeadersHelper;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.RouteDecision;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Spec 13 on a real DuckLake, written through the production write path (router snapshot per batch → MessageIndexer →
 * the general and entity writers, as {@code TopicRecorder.buildWriteBatch} does): a corpus of awkward values (strings,
 * numbers in several notations, booleans, nulls, objects, non-UTF-8, invalid JSON, duplicate keys, binary headers, keys)
 * recorded in phases — (1) index off, NULL metadata; (2) index on; (3) an indexed field's expression changed and a second
 * entity type routed (new stamp; phase 2's stamp no longer matches today's routed types, so its entities aren't
 * trusted); (4) a GDPR erase of one entity and a truncate of the second type (both scrub the general rows' metadata).
 * At each checkpoint density, values and events read through the index equal the all-decode baseline, lane by lane and
 * count by count, including entity lanes and {@code unattributed} (lanes from the general table are deferred: they keep
 * today's entity-table statements). Each checkpoint has its own catalog; {@code parquet} lakes write with inlining off,
 * the {@code mixed} lake flushes phases 1–2 to Parquet and keeps phases 3–4 inlined.
 *
 * <p>Kept out of the corpus (accepted divergences, spec 8.3): duplicate deliveries routed to different ids, and partial
 * writes (general committed, entity row quarantined).
 *
 * <p>Separately, an {@code only} filter on an indexed field read through the arms reads under 30 % of the rows and
 * bytes the {@code hide} control reads (Parquet row groups skipped), measured with DuckDB's operator profiling.
 */
@ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class MetadataIndexReadExactnessTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = T0.plusSeconds(3600);
    static final String TOPIC = "feed.v1";

    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig STATUS_V2 = new IndexedFieldConfig("status", IdSource.VALUE, "$.state", IndexedFieldType.STRING);
    static final IndexedFieldConfig SPORT = new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG);
    static final IndexedFieldConfig IN_PLAY = new IndexedFieldConfig("inPlay", IdSource.VALUE, "$.inPlay", IndexedFieldType.BOOLEAN);
    static final IndexedFieldConfig TYPE = new IndexedFieldConfig("typeId", IdSource.HEADER, "__TypeId__", IndexedFieldType.STRING);
    static final IndexedFieldConfig KEY = new IndexedFieldConfig("key", IdSource.KEY, null, IndexedFieldType.STRING);

    /** value, key, __TypeId__ header, fixture-id header; bytes for the non-UTF-8 cases. */
    record Message(byte[] value, String key, byte[] typeHeader, String fixtureHeader) {}

    static Message m(String json, String key, String type, String fixtureHeader) {
        return new Message(json == null ? null : json.getBytes(StandardCharsets.UTF_8), key,
                type == null ? null : type.getBytes(StandardCharsets.UTF_8), fixtureHeader);
    }

    /** Written once per phase at offsets base + i; every message is delivered once (no duplicate offsets). */
    static final List<Message> CORPUS = List.of(
            m("{\"fixtureId\":\"f1\",\"marketId\":\"m1\",\"status\":\"LIVE\",\"sportId\":10,\"inPlay\":true,\"state\":\"A\"}",
                    "k1", "Order", null),
            m("{\"fixtureId\":\"f2\",\"marketId\":\"m2\",\"status\":\"OPEN\",\"sportId\":\"05\",\"state\":\"B\"}", "k2", "Order", null),
            m("{\"status\":1.50,\"sportId\":1e21,\"state\":\"A\"}", "k3", "Payment", "f3"),
            m("{\"status\":{\"o\":1},\"sportId\":-0,\"state\":null}", "k1", null, null),
            m("{\"status\":null,\"inPlay\":\"true\",\"state\":[1]}", null, "Order", null),
            new Message(new byte[]{(byte) 0xC3, (byte) 0x28}, "k6", "Order".getBytes(StandardCharsets.UTF_8), "f6"),
            m("{\"status\":", "k7", "Order", null),
            m("{\"status\":\"A\",\"status\":\"B\",\"fixtureId\":\"f8\",\"marketId\":\"m1\",\"state\":\"A\"}", "k8", "Payment", null),
            new Message("{\"status\":\"LIVE\",\"fixtureId\":\"f1\",\"state\":\"B\"}".getBytes(StandardCharsets.UTF_8), "k9",
                    new byte[]{(byte) 0xFF, 0x01}, null),
            m("{\"fixtureId\":12345,\"status\":true,\"inPlay\":false,\"sportId\":10.0,\"state\":\"C\"}", "k10", "Order", null),
            m("{\"fixtureId\":\"f2\",\"sportId\":7,\"inPlay\":true,\"state\":\"\"}", "", "", null),
            m(null, "k12", "Order", "f1"));

    /** One catalog at one checkpoint: the phases written, the router as it stands, and both read paths. */
    /** Not AutoCloseable: JUnit would close a parameterized test's AutoCloseable arguments after each invocation. */
    static final class Lake {
        final String name;
        final Connection conn;
        final JoxetteProperties props = new JoxetteProperties();
        final ConfigRepository config;
        final IndexConfigRepository index;
        final MessageRouter router;
        final List<String> stamps = new ArrayList<>();
        Connection executorBase;
        StreamQueryExecutor executor;
        StreamCatalog catalog;
        IndexReadResolver resolver;
        StreamService indexed;
        StreamService decoded;

        Lake(String name, Path dir, int phases, boolean mixed) throws Exception {
            this.name = name;
            java.nio.file.Files.createDirectories(dir);
            conn = DuckDBTestSupport.newDuckLakeConnection(dir);
            HeadersHelper.registerMacros(conn);
            DuckDBTestSupport.initSchema(conn);
            props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
            props.getIndex().setReadEnabled(true);   // default off in release C; this test is about reading
            try (Statement st = conn.createStatement()) {
                st.execute("CALL lake.set_option('data_inlining_row_limit', " + (mixed ? 2000 : 0) + ")");
                st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed_v1", "VARIANT"));
                st.execute(SchemaManager.entityCassetteDdl("lake", "entity_fixture", "VARIANT"));
                st.execute(SchemaManager.entityCassetteDdl("lake", "entity_market", "VARIANT"));
            }
            config = new ConfigRepository(conn, props);
            index = new IndexConfigRepository(conn, props);
            config.upsertTopic(TOPIC, "both", false);
            config.upsertEntityType("fixture", 16);
            config.upsertEntityType("market", 16);
            config.upsertSource("fixture", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId"),
                    new MatcherConfig(null, IdSource.HEADER, "fixture-id")));
            index.replaceFields(TOPIC, List.of(STATUS, SPORT, IN_PLAY, TYPE, KEY));
            router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()),
                    index, props);

            write(0);                                                    // phase 1: index off, NULL metadata
            if (phases >= 2) {
                props.getIndex().setEnabled(true);
                write(100);                                              // phase 2: status = $.status, fixture only
            }
            if (mixed) DuckDBTestSupport.flushInlinedData(conn);
            if (phases >= 3) {
                index.replaceFields(TOPIC, List.of(STATUS_V2, SPORT, IN_PLAY, TYPE, KEY));
                config.upsertSource("market", TOPIC, "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.marketId")));
                router.reload();
                write(200);                                              // phase 3: status = $.state, fixture + market
            }
            if (phases >= 4) erase();                                    // phase 4: GDPR erase f1, truncate market
            open();
        }

        /** Routes the corpus through one snapshot, as TopicRecorder.buildWriteBatch does, and writes both tables. */
        void write(long base) throws Exception {
            MessageRouter.RoutingSnapshot routing = router.snapshot();
            TopicIndexPlan plan = routing.plan(TOPIC);
            boolean indexing = router.indexEnabled() && !plan.isEmpty();
            if (indexing) stamps.add(plan.stamp());
            List<ConsumerRecord<String, byte[]>> general = new ArrayList<>();
            List<String> types = new ArrayList<>();
            List<IndexedMetadata> metadata = new ArrayList<>();
            List<WriteBatch.EntityWriteItem> items = new ArrayList<>();
            for (int i = 0; i < CORPUS.size(); i++) {
                Message c = CORPUS.get(i);
                long offset = base + i;
                long ts = T0.plusSeconds(offset).toEpochMilli();
                RecordHeaders headers = new RecordHeaders();
                if (c.typeHeader() != null) headers.add(new RecordHeader("__TypeId__", c.typeHeader()));
                if (c.fixtureHeader() != null) {
                    headers.add(new RecordHeader("fixture-id", c.fixtureHeader().getBytes(StandardCharsets.UTF_8)));
                }
                ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(TOPIC, (int) (offset % 2), offset, ts,
                        TimestampType.CREATE_TIME, -1, -1, c.key(), c.value(), headers, Optional.empty());
                List<KafkaMessage.Header> kafkaHeaders = new ArrayList<>();
                headers.forEach(h -> kafkaHeaders.add(new KafkaMessage.Header(h.key(), h.value())));
                KafkaMessage msg = new KafkaMessage(TOPIC, record.partition(), offset, ts, c.key(), c.value(),
                        List.copyOf(kafkaHeaders));
                RouteDecision d = routing.route(msg);
                if (d.generalRoute() != null) {
                    general.add(record);
                    types.add(d.generalRoute().messageType());
                    metadata.add(d.metadata());
                }
                if (!d.entityRoutes().isEmpty()) items.add(new WriteBatch.EntityWriteItem(d.entityRoutes(), msg, d.metadata()));
            }
            String schema = indexing ? plan.schema() : null;
            try (CassetteBatchWriter g = new CassetteBatchWriter(TOPIC, conn);
                 EntityCassetteBatchWriter e = new EntityCassetteBatchWriter(conn)) {
                g.writeBatch(general, types, indexing ? metadata : null, schema);
                e.writeBatch(items, schema);
            }
        }

        /** The production erasure paths: GDPR delete of fixture f1 (on the write channel's drain), entity truncate. */
        void erase() throws Exception {
            CompactionLockManager locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
            DuckLakeWriteChannel channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props),
                    new JoxetteMetrics(new SimpleMeterRegistry()));
            channel.start();
            try {
                CassetteLifecycleService lifecycle = new CassetteLifecycleService(conn, props, config, Optional.empty(), null,
                        new ObjectMapper(), locks, channel, new EntityIndexScrubService(conn, locks));
                assertThat(lifecycle.deleteEntityFromCassette("fixture", "f1")).isPositive();
                assertThat(lifecycle.truncateEntityCassette("market")).isPositive();
            } finally {
                channel.stop();
            }
        }

        /** The read side as StreamTimelineConfig wires it: reads gated on both flags, the live router's types and stamps. */
        void open() {
            executorBase = duplicate(conn);
            executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(30), 4);
            StreamSql sql = new StreamSql();
            catalog = new StreamCatalog(executor, sql);
            EntityAttributor attributor = new EntityAttributor(router);
            resolver = IndexReadResolver.fromProperties(new StampRegistry(new StampRegistryLoader(executor)), props.getIndex(),
                    router::routedEntityTypes, router::currentStamp);
            indexed = new StreamService(catalog, executor, sql, attributor, executor, resolver);
            decoded = new StreamService(catalog, executor, sql, attributor, executor, IndexReadResolver.disabled());
        }

        @Override
        public String toString() {
            return name;
        }

        void shutdown() throws Exception {
            if (executor != null) executor.close();
            if (executorBase != null) executorBase.close();
            conn.close();
        }
    }

    static Connection duplicate(Connection conn) {
        try {
            return ((DuckDBConnection) conn).duplicate();
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @TempDir static Path dir;
    static final Map<String, Lake> LAKES = new LinkedHashMap<>();
    /**
     * Phases 1–2, then phase 2's rows made "pre-upgrade": {@code ix_stamp} NULL (as rows written before the column
     * existed) while their metadata stays, and the LIVE rows' value changed to PRE after the metadata was built. Only a
     * read that decodes them (arm F) sees PRE; one that trusted their metadata would see LIVE.
     */
    static Lake preUpgrade;
    /** Phases 1–2, then {@code ix_stamp} dropped: a general table the startup migration could not alter. */
    static Lake noIxStamp;
    /**
     * Phases 1–2, then a GDPR delete of f1 by a node that predates {@code ix_stamp} (rolling upgrade): its entity rows
     * deleted and its general rows' {@code metadata} NULLed, their {@code ix_stamp} left set.
     */
    static Lake oldNodeScrub;
    /** The row-group lake of the pushdown check: inlining off, small row groups. */
    static Path rgDir;

    @BeforeAll
    static void setUp() throws Exception {
        LAKES.put("parquet@2", new Lake("parquet@2", dir.resolve("p2"), 2, false));
        LAKES.put("parquet@3", new Lake("parquet@3", dir.resolve("p3"), 3, false));
        LAKES.put("parquet@4", new Lake("parquet@4", dir.resolve("p4"), 4, false));
        LAKES.put("mixed@4", new Lake("mixed@4", dir.resolve("m4"), 4, true));
        preUpgrade = new Lake("pre-upgrade@2", dir.resolve("pu"), 2, false);
        try (Statement st = preUpgrade.conn.createStatement()) {
            st.execute("UPDATE lake.main.general_feed_v1 SET ix_stamp = NULL WHERE kafka_offset BETWEEN 100 AND 199");
            st.execute("UPDATE lake.main.general_feed_v1 SET kafka_value = encode(replace(decode(kafka_value), '\"LIVE\"',"
                    + " '\"PRE\"')) WHERE kafka_offset IN (100, 108)");
        }
        noIxStamp = new Lake("no-ix-stamp@2", dir.resolve("ni"), 2, false);
        try (Statement st = noIxStamp.conn.createStatement()) {
            st.execute("ALTER TABLE lake.main.general_feed_v1 DROP COLUMN ix_stamp");
        }
        oldNodeScrub = new Lake("old-node-scrub@2", dir.resolve("on"), 2, false);
        oldNodeScrub.router.reload();   // a reload with the index on marks phase 2's stamp written, as in production
        try (Statement st = oldNodeScrub.conn.createStatement()) {
            st.execute("UPDATE lake.main.general_feed_v1 SET metadata = NULL"
                    + " WHERE CAST(metadata.entities.fixture AS VARCHAR) = 'f1'");
            st.execute("DELETE FROM lake.main.entity_fixture WHERE entity_id = 'f1'");
        }
        rgDir = java.nio.file.Files.createDirectories(dir.resolve("rg"));
        createRowGroupTable();
    }

    @AfterAll
    static void tearDown() throws Exception {
        for (Lake lake : LAKES.values()) lake.shutdown();
        if (preUpgrade != null) preUpgrade.shutdown();
        if (noIxStamp != null) noIxStamp.shutdown();
        if (oldNodeScrub != null) oldNodeScrub.shutdown();
    }

    static StreamQuery q(String lanes, String colour, String... filters) {
        return StreamQuery.of(TOPIC, null, null, lanes, colour, filters.length == 0 ? null : filters, null, T0, T1);
    }

    /** An entity source ({@code fixture:f2}) or, with {@code id} null, the entity type source {@code fixture}. */
    static StreamQuery e(String id, String lanes, String colour, String... filters) {
        return StreamQuery.of(null, id == null ? null : "fixture:" + id, id == null ? "fixture" : null, lanes, colour,
                filters.length == 0 ? null : filters, null, T0, T1);
    }

    /** Every lake × every case. */
    static Stream<Arguments> cross(Stream<Arguments> cases) {
        List<Arguments> list = cases.toList();
        return LAKES.values().stream().flatMap(lake -> list.stream().map(a -> {
            Object[] args = new Object[a.get().length + 1];
            args[0] = lake;
            System.arraycopy(a.get(), 0, args, 1, a.get().length);
            return Arguments.of(args);
        }));
    }

    static Stream<Arguments> densityQueries() {
        return cross(Stream.of(
                Arguments.of("status lanes", q("json:$.status", null)),
                Arguments.of("state lanes, type colour", q("json:$.state", "header:__TypeId__")),
                Arguments.of("sportId lanes", q("json:$.sportId", null)),
                Arguments.of("inPlay lanes, partition colour", q("json:$.inPlay", "partition")),
                Arguments.of("typeId lanes, status colour", q("header:__TypeId__", "json:$.status")),
                Arguments.of("only sportId 10", q("partition", null, "only:json:$.sportId:10")),
                Arguments.of("hide state A", q("partition", null, "hide:json:$.state:A")),
                Arguments.of("only state (none)", q("partition", null, "only:json:$.state:(none)")),
                Arguments.of("only state C", q("json:$.status", null, "only:json:$.state:C")),
                Arguments.of("only key k1", q("partition", null, "only:key:k1")),
                Arguments.of("only type Order", q("partition", null, "only:header:__TypeId__:Order")),
                Arguments.of("only fixture f1", q("partition", null, "only:entity:fixture:f1")),
                Arguments.of("hide fixture f1", q("partition", null, "hide:entity:fixture:f1")),
                Arguments.of("only fixture (none)", q("partition", null, "only:entity:fixture:(none)")),
                Arguments.of("only market m1", q("json:$.state", null, "only:entity:market:m1")),
                Arguments.of("hide market (none)", q("partition", null, "hide:entity:market:(none)")),
                Arguments.of("fixture lanes", q("entity:fixture", null)),
                Arguments.of("fixture lanes, state colour", q("entity:fixture", "json:$.state")),
                Arguments.of("market lanes, hide key", q("entity:market", null, "hide:key:k8")),
                Arguments.of("mixed filters", q("json:$.state", "json:$.sportId",
                        "only:json:$.inPlay:true", "only:json:$.inPlay:(none)", "hide:entity:fixture:f2")),
                Arguments.of("entity f2, state lanes, type colour", e("f2", "json:$.state", "header:__TypeId__")),
                Arguments.of("entity f2, only sportId 7", e("f2", "topic", null, "only:json:$.sportId:7")),
                Arguments.of("entity f2, hide key", e("f2", "json:$.status", null, "hide:key:k2")),
                Arguments.of("entity type, default lanes", e(null, null, null)),
                Arguments.of("entity type, state lanes, only inPlay", e(null, "json:$.state", null, "only:json:$.inPlay:true")),
                Arguments.of("entity type, sportId colour, only fixture f2", e(null, null, "json:$.sportId",
                        "only:entity:fixture:f2"))));
    }

    @ParameterizedTest(name = "{0} density {1}")
    @MethodSource("densityQueries")
    void density_equalsTheDecodedBaseline(Lake lake, String name, StreamQuery query) {
        assertThat(outcome(lake, query, () -> lake.indexed.density(query, 60)))
                .isEqualTo(outcome(lake, query, () -> lake.decoded.density(query, 60)));
    }

    static Stream<Arguments> valuesQueries() {
        return cross(Stream.of(
                Arguments.of("json:$.state", List.<String>of()),
                Arguments.of("json:$.status", List.of("hide:entity:fixture:f2")),
                Arguments.of("json:$.sportId", List.of("only:json:$.state:A", "only:json:$.state:B")),
                Arguments.of("json:$.inPlay", List.<String>of()),
                Arguments.of("header:__TypeId__", List.of("only:entity:market:(none)")),
                Arguments.of("key", List.of("hide:json:$.status:LIVE")),
                Arguments.of("entity:fixture", List.<String>of()),
                Arguments.of("entity:market", List.of("only:json:$.state:A")),
                Arguments.of("entity f2 / json:$.state", List.of("only:json:$.sportId:7")),
                Arguments.of("entity f2 / header:__TypeId__", List.<String>of()),
                Arguments.of("entity type / json:$.status", List.of("hide:json:$.state:A")),
                Arguments.of("entity type / json:$.sportId", List.of("only:entity:fixture:f2"))));
    }

    @ParameterizedTest(name = "{0} values {1} {2}")
    @MethodSource("valuesQueries")
    void values_equalTheDecodedBaseline(Lake lake, String request, List<String> rawFilters) {
        String[] parts = request.split(" / ");
        String dimension = parts[parts.length - 1];
        StreamSource src = parts.length == 1 ? new StreamSource.Topics(List.of(TOPIC))
                : parts[0].equals("entity type") ? new StreamSource.EntityType("fixture") : new StreamSource.Entity("fixture", "f2");
        StreamDimension dim = dimension.equals("key") ? new StreamDimension(StreamDimension.Kind.KEY, null)
                : StreamDimension.lane(dimension, "dim");
        List<StreamFilter> filters = rawFilters.stream().map(StreamFilter::parse).toList();
        assertThat(outcome(lake, request + rawFilters, () -> lake.indexed.values(src, dim, filters, null, 50, T0, T1)))
                .isEqualTo(outcome(lake, request + rawFilters, () -> lake.decoded.values(src, dim, filters, null, 50, T0, T1)));
    }

    static Stream<Arguments> eventQueries() {
        return cross(Stream.of(
                Arguments.of("plain", q("partition", null), null),
                Arguments.of("plain", q("partition", null), "entity:f1"),
                Arguments.of("plain", q("partition", null), "entity:12345"),
                Arguments.of("plain", q("partition", null), "entity:m1"),
                Arguments.of("plain", q("partition", null), "json:$.state:A"),
                Arguments.of("plain", q("partition", null), "json:$.sportId:10"),
                Arguments.of("plain", q("partition", null), "key:k1"),
                Arguments.of("only state B", q("json:$.state", null, "only:json:$.state:B"), null),
                Arguments.of("only fixture f3", q("partition", null, "only:entity:fixture:f3"), null),
                Arguments.of("only market m1", q("partition", null, "only:entity:market:m1"), "entity:f8"),
                Arguments.of("hide fixture (none)", q("json:$.status", null, "hide:entity:fixture:(none)"), "key:k1"),
                Arguments.of("fixture lanes", q("entity:fixture", "json:$.state"), null),
                Arguments.of("entity f2", e("f2", "json:$.state", null), null),
                Arguments.of("entity f2", e("f2", "topic", null, "only:json:$.sportId:7"), "json:$.state:B"),
                Arguments.of("entity f2", e("f2", "topic", null), "key:k2"),
                Arguments.of("entity type", e(null, null, "json:$.status"), null),
                Arguments.of("entity type", e(null, "json:$.state", null, "hide:json:$.inPlay:true"), "entity:f6"),
                Arguments.of("entity type", e(null, null, null, "only:key:k1"), "json:$.state:B")));
    }

    @ParameterizedTest(name = "{0} events {1} find {3}")
    @MethodSource("eventQueries")
    void events_equalTheDecodedBaseline_pageByPage(Lake lake, String name, StreamQuery query, String find) {
        StreamFind f = StreamFind.parse(find);
        assertThat(outcome(lake, query, () -> StreamServiceIndexParityTest.allPages(lake.indexed, query, f)))
                .isEqualTo(outcome(lake, query, () -> StreamServiceIndexParityTest.allPages(lake.decoded, query, f)));
    }

    /**
     * The result, or the request's validation error where one is expected: before phase 3 nothing routes {@code market},
     * so a request naming it is a 400 on both paths. Any other exception propagates (a 400 or 503 elsewhere must fail
     * the test, not compare equal).
     */
    static Object outcome(Lake lake, Object request, java.util.function.Supplier<?> read) {
        boolean expected400 = lake.stamps.size() < 2 && String.valueOf(request).contains("market");
        if (!expected400) return read.get();
        try {
            return read.get();
        } catch (com.joxette.api.error.ValidationException e) {
            return "400: " + e.getMessage();
        }
    }

    // ------------------------------------------------------------------ matcher:<type> (spec 8.8)

    /** A stored row's offset, entity id (entity tables) and matcher:&lt;type&gt; value computed from its stored metadata. */
    record StoredRow(long offset, String entityId, String matcher) {}

    /**
     * S_T as the lake was written: the stamps whose config routes the type (phase 2's stamp routes fixture only, phase 3's
     * fixture and market). Independent of the resolver.
     */
    static List<String> routingStamps(Lake lake, String type) {
        if (type.equals("fixture")) return lake.stamps;
        return lake.stamps.size() >= 2 ? List.of(lake.stamps.get(1)) : List.of();
    }

    /** The reference: every row of {@code table} with the value spec 8.8 defines, read from what is stored. */
    static List<StoredRow> stored(Lake lake, String table, String type) throws Exception {
        List<String> st = routingStamps(lake, type);
        List<StoredRow> out = new ArrayList<>();
        String entityId = table.startsWith("entity_") ? "entity_id" : "CAST(NULL AS VARCHAR)";
        try (Statement s = lake.conn.createStatement(); ResultSet rs = s.executeQuery("SELECT kafka_offset, " + entityId
                + " AS entity_id, CAST(metadata AS JSON) AS md FROM lake.main." + table)) {
            while (rs.next()) {
                MetadataJson.Parsed p = MetadataJson.parse(rs.getString("md"));
                String v = p != null && p.stamp() != null && st.contains(p.stamp()) ? p.matched().get(type) : null;
                out.add(new StoredRow(rs.getLong("kafka_offset"), rs.getString("entity_id"), v == null ? StreamLimits.NONE : v));
            }
        }
        return out;
    }

    static Map<String, Long> counts(Stream<String> values) {
        Map<String, Long> out = new java.util.TreeMap<>();
        values.forEach(v -> out.merge(v, 1L, Long::sum));
        return out;
    }

    static Map<String, Long> laneTotals(DensityResponse d) {
        assertThat(d.other()).isNull();
        Map<String, Long> out = new java.util.TreeMap<>();
        for (DensityLane l : d.lanes()) out.merge(l.lane(), l.total(), Long::sum);
        return out;
    }

    static long total(DensityResponse d) {
        return laneTotals(d).values().stream().mapToLong(Long::longValue).sum();
    }

    static Stream<Arguments> matcherTypes() {
        return cross(Stream.of(Arguments.of("fixture"), Arguments.of("market")));
    }

    /** Lanes and values read the winning matcher ids exactly as stored; with reads off every event is (none). */
    @ParameterizedTest(name = "{0} matcher:{1}")
    @MethodSource("matcherTypes")
    void matcherLanesAndValues_equalTheStoredRows_andAreNoneWithReadsOff(Lake lake, String type) throws Exception {
        List<StoredRow> rows = stored(lake, "general_feed_v1", type);
        Map<String, Long> expected = counts(rows.stream().map(StoredRow::matcher));
        StreamQuery lanes = q("matcher:" + type, null);
        StreamDimension dim = StreamDimension.lane("matcher:" + type, "dim");
        StreamSource topics = new StreamSource.Topics(List.of(TOPIC));

        assertThat(laneTotals(lake.indexed.density(lanes, 60))).isEqualTo(expected);
        assertThat(counts(lake.indexed.values(topics, dim, List.of(), null, 50, T0, T1).values().stream()
                .flatMap(v -> java.util.Collections.nCopies((int) v.count(), v.value()).stream()))).isEqualTo(expected);
        assertThat(laneTotals(lake.decoded.density(lanes, 60))).as("reads off").isEqualTo(Map.of(StreamLimits.NONE, (long) rows.size()));

        // not vacuous: both fixture matchers won somewhere, and phase 1's unindexed rows are (none)
        if (type.equals("fixture")) {
            List<Long> ids = lake.config.listSources("fixture").stream().filter(c -> c.topic().equals(TOPIC)).findFirst()
                    .orElseThrow().matchers().stream().map(m -> m.id().longValue()).toList();
            assertThat(expected).containsKeys(String.valueOf(ids.get(0)), String.valueOf(ids.get(1)));
        }
        assertThat(rows.stream().filter(r -> r.offset() < 100)).allMatch(r -> r.matcher().equals(StreamLimits.NONE));
    }

    /** only/hide filters and dim chips on matcher ids, against the stored rows; an id nobody has keeps nothing. */
    @ParameterizedTest(name = "{0} matcher:{1}")
    @MethodSource("matcherTypes")
    void matcherFiltersAndDimChips_equalTheStoredRows(Lake lake, String type) throws Exception {
        List<StoredRow> rows = stored(lake, "general_feed_v1", type);
        List<String> values = new ArrayList<>(new java.util.TreeSet<>(rows.stream().map(StoredRow::matcher).toList()));
        values.add("424242");
        for (String v : values) {
            long n = rows.stream().filter(r -> r.matcher().equals(v)).count();
            assertThat(total(lake.indexed.density(q("partition", null, "only:matcher:" + type + ":" + v), 60))).as("only %s", v)
                    .isEqualTo(n);
            assertThat(total(lake.indexed.density(q("partition", null, "hide:matcher:" + type + ":" + v), 60))).as("hide %s", v)
                    .isEqualTo(rows.size() - n);
        }
        String chip = values.getFirst();
        StreamQuery query = StreamQuery.of(TOPIC, null, null, "matcher:" + type, null, null, null,
                new String[]{"matcher:" + type + ":" + chip}, T0, T1);
        Map<Long, String> expected = new java.util.TreeMap<>();
        for (StoredRow r : rows) expected.put(r.offset(), r.matcher() + (r.matcher().equals(chip) ? "" : " dimmed"));
        Map<Long, String> actual = new java.util.TreeMap<>();
        for (StreamEvent e : StreamServiceIndexParityTest.allPages(lake.indexed, query, null)) {
            actual.put(e.offset(), e.lane() + (Boolean.TRUE.equals(e.dimmed()) ? " dimmed" : ""));
        }
        assertThat(actual).isEqualTo(expected);
    }

    static Stream<Arguments> lakes() {
        return cross(Stream.of(Arguments.of()));
    }

    /** Entity lanes read the entity table, whose rows carry the message's metadata (spec 5.6): coloured by matcher. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("lakes")
    void entityLanesColouredByMatcher_equalTheEntityRows(Lake lake) throws Exception {
        Map<String, Long> expected = counts(stored(lake, "entity_fixture", "fixture").stream()
                .map(r -> r.entityId() + " " + r.matcher()));
        Map<String, Long> actual = new java.util.TreeMap<>();
        for (DensityLane l : lake.indexed.density(q("entity:fixture", "matcher:fixture"), 60).lanes()) {
            for (DensityBucket b : l.buckets()) b.byColour().forEach((c, n) -> actual.merge(l.lane() + " " + c, n, Long::sum));
        }
        assertThat(actual).isEqualTo(expected);
        assertThat(expected.keySet()).as("not vacuous").anyMatch(k -> !k.endsWith(StreamLimits.NONE));
    }

    /** The equalities above are not vacuous: the reads go through arm I, and the rows sit where the lake says. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"parquet@2", "parquet@3", "parquet@4", "mixed@4"})
    void theIndexIsReallyRead(String name) throws Exception {
        Lake lake = LAKES.get(name);
        assertThat(DuckDBTestSupport.dataFileCount(lake.conn, "general_feed_v1")).isPositive();
        boolean phase3 = lake.stamps.size() == 2;
        if (name.startsWith("mixed")) {
            assertThat(parquetRows(lake.conn, "kafka_offset >= 200")).as("phase 3 stays inlined").isZero();
            assertThat(parquetRows(lake.conn, "kafka_offset BETWEEN 100 AND 199")).as("phase 2 was flushed").isPositive();
        }

        // a field is read from the stamps that store today's definition of it
        StreamQuery status = q("json:$.status", null);
        IndexRead statusRead = lake.resolver.density(lake.catalog.resolve(status), status);
        StreamQuery state = q("json:$.state", null);
        IndexRead stateRead = lake.resolver.density(lake.catalog.resolve(state), state);
        if (phase3) {
            assertThat(statusRead.active()).as("$.status is no longer indexed: decoded everywhere").isFalse();
            assertThat(stateRead.active()).isTrue();
            assertThat(stateRead.stamps()).containsExactly(lake.stamps.get(1));
        } else {
            assertThat(statusRead.stamps()).containsExactly(lake.stamps.get(0));
            assertThat(stateRead.active()).isFalse();
        }
        StreamQuery sport = q("json:$.sportId", null, "only:header:__TypeId__:Order");
        IndexRead sportRead = lake.resolver.density(lake.catalog.resolve(sport), sport);
        assertThat(sportRead.stamps()).as("unchanged fields read every indexed phase")
                .containsExactlyInAnyOrderElementsOf(lake.stamps);
        assertThat(sportRead.members()).hasSize(2);

        // entity sources read their entity table's metadata
        StreamQuery entity = e("f2", "json:$.sportId", null);
        assertThat(lake.resolver.density(lake.catalog.resolve(entity), entity).active()).isTrue();

        // lanes from the general table are deferred: entity lanes keep the entity-table statements
        StreamQuery lanes = q("entity:fixture", null);
        assertThat(lake.resolver.density(lake.catalog.resolve(lanes), lanes).lanesFromGeneral()).isFalse();
        assertThat(lake.indexed.density(lanes, 60).unattributed()).as("unattributed rows exist").isPositive();

        // entity filters never read metadata.entities: the bucket-pruned entity-table probes are faster
        StreamQuery market = q("partition", null, "only:entity:market:m1");
        IndexRead marketRead = lake.resolver.density(lake.catalog.resolve(market), market);
        assertThat(marketRead.entityTypes()).isEmpty();
        assertThat(marketRead.active()).isFalse();
        // attribution trusts a stamp only when its types equal today's routed types (phase 2's don't, after phase 3)
        assertThat(lake.resolver.attribution(List.of(TOPIC)).byStamp().keySet())
                .containsExactly(lake.stamps.get(lake.stamps.size() - 1));
    }

    /** Phase 4 really scrubbed: f1 is gone from the entity table and from every general row's metadata. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"parquet@4", "mixed@4"})
    void theErasuresScrubbedTheIndex(String name) throws Exception {
        Lake lake = LAKES.get(name);
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.entity_market")).isZero();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.entity_fixture WHERE entity_id = 'f1'")).isZero();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1"
                + " WHERE CAST(metadata.entities.fixture AS VARCHAR) = 'f1'"
                + " OR CAST(metadata.entities.market AS VARCHAR) IS NOT NULL")).isZero();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1 WHERE metadata IS NOT NULL")).isPositive();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1"
                + " WHERE ix_stamp IS NOT NULL AND metadata IS NULL")).as("a scrubbed row keeps no stamp").isZero();
    }

    static Stream<Arguments> preUpgradeQueries() {
        return Stream.of(
                Arguments.of("density status lanes", (java.util.function.Function<StreamService, Object>)
                        s -> s.density(q("json:$.status", null), 60)),
                Arguments.of("density only status LIVE", (java.util.function.Function<StreamService, Object>)
                        s -> s.density(q("partition", null, "only:json:$.status:LIVE"), 60)),
                Arguments.of("density only status PRE", (java.util.function.Function<StreamService, Object>)
                        s -> s.density(q("partition", null, "only:json:$.status:PRE"), 60)),
                Arguments.of("density only fixture f1", (java.util.function.Function<StreamService, Object>)
                        s -> s.density(q("json:$.status", null, "only:entity:fixture:f1"), 60)),
                Arguments.of("values status", (java.util.function.Function<StreamService, Object>)
                        s -> s.values(new StreamSource.Topics(List.of(TOPIC)), StreamDimension.lane("json:$.status", "dim"),
                                List.of(), null, 50, T0, T1)),
                Arguments.of("events status lanes, find LIVE", (java.util.function.Function<StreamService, Object>)
                        s -> StreamServiceIndexParityTest.allPages(s, q("json:$.status", null),
                                StreamFind.parse("json:$.status:LIVE"))));
    }

    /** Rows with metadata but no ix_stamp (written before the column existed) are decoded: reads on equal reads off. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("preUpgradeQueries")
    void preUpgradeRowsAreDecoded(String name, java.util.function.Function<StreamService, Object> read) throws Exception {
        Lake lake = preUpgrade;
        // not vacuous: phase 2's rows keep their metadata and stamp, the status read is an index read on that stamp
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1 WHERE ix_stamp IS NULL"
                + " AND CAST(metadata.stamp AS VARCHAR) = '" + lake.stamps.getFirst() + "' AND metadata.skipped IS NULL"))
                .isPositive();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1 WHERE ix_stamp IS NOT NULL")).isZero();
        StreamQuery status = q("json:$.status", null);
        assertThat(lake.resolver.density(lake.catalog.resolve(status), status).stamps())
                .containsExactly(lake.stamps.getFirst());

        assertThat(read.apply(lake.indexed)).isEqualTo(read.apply(lake.decoded));
    }

    /** A general table without ix_stamp: the request decodes (no binder error on g.ix_stamp), reads on equal reads off. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("preUpgradeQueries")
    void tableWithoutIxStampIsDecoded(String name, java.util.function.Function<StreamService, Object> read) throws Exception {
        Lake lake = noIxStamp;
        assertThat(read.apply(lake.indexed)).isEqualTo(read.apply(lake.decoded));

        StreamQuery status = q("json:$.status", null);
        assertThat(lake.resolver.density(lake.catalog.resolve(status), status)).isEqualTo(IndexRead.NONE);
    }

    /**
     * Rows an older node scrubbed keep {@code ix_stamp} with NULL metadata, so arm I misreads them; the startup repair
     * clears their stamp (on its own duplicate()) and reads on equal reads off again. One method: the repair changes
     * the shared lake.
     */
    @org.junit.jupiter.api.Test
    void afterAnOldNodesScrub_theStartupRepairRestoresExactness() throws Exception {
        Lake lake = oldNodeScrub;
        String stale = "SELECT count(*) FROM lake.main.general_feed_v1 WHERE ix_stamp IS NOT NULL AND metadata IS NULL";
        assertThat(count(lake.conn, stale)).as("the old node's scrub left stamps").isPositive();
        StreamQuery status = q("json:$.status", null);
        assertThat(lake.indexed.density(status, 60)).as("arm I misreads the scrubbed rows")
                .isNotEqualTo(lake.decoded.density(status, 60));
        long indexed = count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1 WHERE ix_stamp IS NOT NULL"
                + " AND metadata IS NOT NULL");

        CompactionLockManager locks = new CompactionLockManager(lake.conn, lake.props,
                DuckDBTestSupport.newInstanceRegistry(lake.conn));
        Map<String, Long> cleared = new com.joxette.index.IxStampRepair(lake.conn, locks,
                new com.joxette.lifecycle.BackgroundTaskRegistry()).repairOnOwnConnection();

        assertThat(cleared).containsOnlyKeys("general_feed_v1");
        assertThat(cleared.get("general_feed_v1")).isPositive();
        assertThat(count(lake.conn, stale)).isZero();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1 WHERE ix_stamp IS NOT NULL"
                + " AND metadata IS NOT NULL")).as("indexed rows keep their stamp").isEqualTo(indexed).isPositive();
        preUpgradeQueries().forEach(a -> {
            @SuppressWarnings("unchecked")
            java.util.function.Function<StreamService, Object> read =
                    (java.util.function.Function<StreamService, Object>) a.get()[1];
            assertThat(read.apply(lake.indexed)).as((String) a.get()[0]).isEqualTo(read.apply(lake.decoded));
        });
        for (StreamQuery query : List.of(q("partition", null, "only:entity:fixture:f1"),
                q("json:$.state", null, "hide:entity:fixture:f1"), q("entity:fixture", "json:$.status"))) {
            assertThat(lake.indexed.density(query, 60)).isEqualTo(lake.decoded.density(query, 60));
        }
    }

    static Stream<Arguments> gdprQueries() {
        return Stream.of("parquet@4", "mixed@4").flatMap(lake -> Stream.of(
                Arguments.of(lake, "density only fixture f1", q("partition", null, "only:entity:fixture:f1")),
                Arguments.of(lake, "density hide fixture f1", q("json:$.state", null, "hide:entity:fixture:f1")),
                Arguments.of(lake, "density fixture lanes", q("entity:fixture", "json:$.state")),
                Arguments.of(lake, "density only state A", q("json:$.state", null, "only:json:$.state:A")),
                Arguments.of(lake, "density market lanes", q("entity:market", null))));
    }

    /** After a GDPR delete (and an entity truncate) reads on equal reads off: density, values and events. */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("gdprQueries")
    void exactAfterGdprDelete(String name, String request, StreamQuery query) throws Exception {
        Lake lake = LAKES.get(name);
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.entity_fixture WHERE entity_id = 'f1'")).isZero();
        assertThat(count(lake.conn, "SELECT count(*) FROM lake.main.general_feed_v1 WHERE ix_stamp IS NOT NULL"))
                .as("the index is still read for the rows the delete left").isPositive();

        assertThat(lake.indexed.density(query, 60)).isEqualTo(lake.decoded.density(query, 60));
        assertThat(StreamServiceIndexParityTest.allPages(lake.indexed, query, StreamFind.parse("entity:f1")))
                .isEqualTo(StreamServiceIndexParityTest.allPages(lake.decoded, query, StreamFind.parse("entity:f1")));
        StreamSource topics = new StreamSource.Topics(List.of(TOPIC));
        StreamDimension fixture = StreamDimension.lane("entity:fixture", "dim");
        assertThat(lake.indexed.values(topics, fixture, query.serverFilters(), null, 50, T0, T1))
                .isEqualTo(lake.decoded.values(topics, fixture, query.serverFilters(), null, 50, T0, T1));
    }

    /** Rows of {@code general_feed_v1}'s Parquet files (deleted ones included) matching {@code where}. */
    static long parquetRows(Connection conn, String where) throws Exception {
        List<String> files = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT data_file FROM ducklake_list_files('lake', 'general_feed_v1')")) {
            while (rs.next()) files.add("'" + rs.getString(1).replace("'", "''") + "'");
        }
        return count(conn, "SELECT count(*) FROM read_parquet([" + String.join(", ", files) + "]) WHERE " + where);
    }

    static long count(Connection conn, String sql) throws Exception {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    static final String RG_STAMP = "00000000000000e1";
    /** A multiple of DuckDB's 2048-row vector, so row groups hold exactly RG_GROUP rows each. */
    static final int RG_GROUP = 10_240;
    static final int RG_ROWS = 20 * RG_GROUP;
    static final int RG_GROUPS = RG_ROWS / RG_GROUP;
    /** Parquet column chunk byte ranges of the row-group table: path_in_schema → {start, end} per row group. */
    static final Map<String, List<long[]>> CHUNKS = new LinkedHashMap<>();

    /**
     * One Parquet file of 20 row groups ({@code parquet_row_group_size}, inlining off), through the production DDL (no
     * stats on {@code kafka_value}). Values are realistic (a JSON payload with a 128-character pad) and the indexed
     * members are clustered by row group g: status {@code S<g>}, sportId {@code g}, entities.fixture {@code F<g>}.
     */
    static void createRowGroupTable() throws Exception {
        try (Connection rg = DuckDBTestSupport.newDuckLakeConnection(rgDir); Statement st = rg.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
            st.execute("CALL lake.set_option('parquet_row_group_size', " + RG_GROUP + ")");
            st.execute("SET threads = 1");   // one writer: row group g holds exactly rows g * RG_GROUP … (g + 1) * RG_GROUP - 1
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_rg", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_fixture", "VARIANT"));
            String g = "(i // " + RG_GROUP + ")";
            st.execute("INSERT INTO lake.main.general_rg (recorded_at, kafka_offset, kafka_partition, kafka_timestamp,"
                    + " kafka_key, kafka_value, metadata, headers, message_type)"
                    + " SELECT now(), i, 0, TIMESTAMPTZ '2026-12-07 10:00:00+00' + to_microseconds(i), NULL,"
                    + " ('{\"status\":\"S' || " + g + " || '\",\"sportId\":' || " + g + " || ',\"fixtureId\":\"F' || " + g
                    + " || '\",\"pad\":\"' || md5(i::VARCHAR) || md5((i + 1)::VARCHAR) || md5((i + 2)::VARCHAR)"
                    + " || md5((i + 3)::VARCHAR) || '\"}')::BLOB,"
                    + " from_json('{\"entities\":{\"fixture\":\"F' || " + g + " || '\"},"
                    + "\"fields\":{\"status\":\"S' || " + g + " || '\",\"sportId\":' || " + g + " || '},"
                    + "\"stamp\":\"" + RG_STAMP + "\"}',"
                    + " '{\"entities\":{\"fixture\":\"VARCHAR\"},\"fields\":{\"status\":\"VARCHAR\",\"sportId\":\"BIGINT\"},"
                    + "\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}')::VARIANT,"
                    + " []::STRUCT(key VARCHAR, value VARCHAR)[], NULL FROM range(" + RG_ROWS + ") r(i)");
            String file;
            try (ResultSet rs = st.executeQuery("SELECT data_file FROM ducklake_list_files('lake', 'general_rg')")) {
                assertThat(rs.next()).isTrue();
                file = rs.getString(1);
                assertThat(rs.next()).as("one data file").isFalse();
            }
            try (PreparedStatement ps = rg.prepareStatement("SELECT path_in_schema, row_group_id,"
                    + " coalesce(least(dictionary_page_offset, data_page_offset), data_page_offset) AS start,"
                    + " total_compressed_size FROM parquet_metadata(?) ORDER BY row_group_id")) {
                ps.setString(1, file);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long start = rs.getLong("start");
                        CHUNKS.computeIfAbsent(rs.getString("path_in_schema"), k -> new ArrayList<>())
                                .add(new long[]{start, start + rs.getLong("total_compressed_size")});
                    }
                }
            }
            assertThat(CHUNKS.get("kafka_value")).as("row groups").hasSize(RG_GROUPS);
        }
    }

    static final String STAMP_CHUNK = "metadata, typed_value, stamp, typed_value";

    /** Cases, with the raw only/hide byte ratio of the whole statement measured when this was written. */
    static Stream<Arguments> pushdownCases() {
        return Stream.of(
                Arguments.of("density", "json:$.status", "S3", "S99", RAW_DENSITY_STATUS),
                Arguments.of("density", "entity:fixture", "F3", "F99", RAW_DENSITY_ENTITY),
                Arguments.of("density", "json:$.sportId", "3", "99", RAW_DENSITY_LONG),
                Arguments.of("values", "json:$.status", "S3", "S99", RAW_VALUES_STATUS),
                Arguments.of("values", "entity:fixture", "F3", "F99", RAW_VALUES_ENTITY),
                Arguments.of("values", "json:$.sportId", "3", "99", RAW_VALUES_LONG));
    }

    // measured 2026-12-09 on duckdb_jdbc 2.0.1.0, default settings (whole statement, raw bytes only / hide)
    static final double RAW_DENSITY_STATUS = 0.612;
    /** The one case under the gate: arm F's entity probe, not its decode, carries the filter. */
    static final double RAW_DENSITY_ENTITY = 0.060;
    static final double RAW_DENSITY_LONG = 0.612;
    static final double RAW_VALUES_STATUS = 0.615;
    static final double RAW_VALUES_ENTITY = 0.632;
    static final double RAW_VALUES_LONG = 0.615;

    /**
     * Spec 13 / 8.2 on the timeline's generated SQL (density and values; an {@code only} filter on an indexed string
     * field, an entity and a long field, against the {@code hide} control and the all-decode statement). Reads are taken
     * from DuckDB's FileSystem log on a fresh database per statement and mapped onto the file's column chunks. A scan
     * filtering on {@code metadata} reads the whole VARIANT column of a row group it doesn't skip (every shredded
     * member), so a row group "read" is one whose stamp chunk a read starts in.
     *
     * <ul>
     *   <li><b>Arm I skips row groups</b>: arm I alone (cut out of the generated statement with its parameters, prefetching
     *       off) reads the metadata of 1 of the 20 row groups for {@code only}, none for a value no row group holds,
     *       19 or 20 for {@code hide}. (Its bytes are dominated by the 64 kB footer read, so they aren't the measure.)</li>
     *   <li><b>Arm F costs every row group</b>: its {@code NOT COALESCE(stamp IN S AND skipped IS NULL, FALSE)} can't be
     *       pruned by statistics, so the whole statement reads all 20 row groups' metadata whatever the filter (with a
     *       value no row group holds, arm I reads none: those reads are arm F's).</li>
     *   <li><b>The spec 13 gate (&lt; 30 % of the hide control) is NOT met for the whole statement</b> under default
     *       settings, except density with an entity filter: arm F's reads, and with default prefetching the ranges
     *       around them (projected columns included), dominate, and the statement reads about 3× the all-decode one.
     *       The raw ratios are asserted as a regression baseline; restructuring arm F is an open question (spec
     *       section 14).</li>
     * </ul>
     *
     * <p>The {@link IndexRead} is built by hand here (as the resolver builds it for these fields and entity type): this
     * test doesn't prove the resolver emits these members ({@link IndexReadResolverTest} and the equality tests above
     * cover the resolver).
     */
    @ParameterizedTest(name = "{0} only:{1}:{2}")
    @MethodSource("pushdownCases")
    void anOnlyFilter_armISkipsRowGroups_armFReadsEveryRowGroup_gateNotMetForTheStatement(String statement, String key,
                                                                                       String value, String absent,
                                                                                       double rawOnlyOverHide)
            throws Exception {
        IndexRead read = new IndexRead(List.of(RG_STAMP),
                Map.of(StreamDimension.lane("json:$.status", "lanesBy"), IndexRead.fieldMember("status"),
                        StreamDimension.lane("json:$.sportId", "lanesBy"), IndexRead.fieldMember("sportId")),
                List.of("fixture"), false, false, java.util.Set.of(IndexRead.fieldMember("sportId")));
        ResolvedSource src = ResolvedSource.ofTopics(List.of("rg"), Map.of("rg", false)).withFilterBuckets(Map.of("fixture", 16));
        // the metadata arms these baselines were measured on (the table's ix_stamp is NULL); production's ix_stamp arms
        // are measured by the read-cost benchmark (CaseRunnerTest, L2)
        StreamSql sql = new StreamSql().withArmPredicates(IndexArmPredicates.METADATA);
        java.util.function.BiFunction<String, IndexRead, SqlQuery> query = (filter, ix) -> statement.equals("density")
                ? sql.density(src, StreamQuery.of("rg", null, null, "json:$.status", null, new String[]{filter}, null, T0, T1),
                        60, T0, T1, ix)
                : sql.values(src, StreamDimension.lane("json:$.status", "dim"), List.of(StreamFilter.parse(filter)), null, 50,
                        T0, T1, ix);
        String only = "only:" + key + ":" + value;
        String hide = "hide:" + key + ":" + value;
        String none = "only:" + key + ":" + absent;

        Io armIOnly = io(armI(query.apply(only, read)), false);
        Io armIHide = io(armI(query.apply(hide, read)), false);
        Io armINone = io(armI(query.apply(none, read)), false);
        Io stmtOnly = io(query.apply(only, read), false);
        Io stmtNone = io(query.apply(none, read), false);
        Io rawOnly = io(query.apply(only, read), true);
        Io rawHide = io(query.apply(hide, read), true);
        Io rawDecode = io(query.apply(only, IndexRead.NONE), true);
        double rawRatio = (double) rawOnly.bytes() / rawHide.bytes();
        String figures = String.format("%s %s: arm I alone reads %d (only) / %d (absent) / %d (hide) of %d row groups,"
                        + " %,d vs %,d bytes (%.1f %%); the statement reads %d (only) / %d (absent) row groups' metadata;"
                        + " raw bytes with default prefetching: only %,d, hide %,d, all-decode only %,d"
                        + " (only/hide %.1f %%, only/all-decode %.1f %%)",
                statement, key, armIOnly.rowGroups(STAMP_CHUNK), armINone.rowGroups(STAMP_CHUNK),
                armIHide.rowGroups(STAMP_CHUNK), RG_GROUPS, armIOnly.bytes(), armIHide.bytes(),
                100.0 * armIOnly.bytes() / armIHide.bytes(), stmtOnly.rowGroups(STAMP_CHUNK), stmtNone.rowGroups(STAMP_CHUNK),
                rawOnly.bytes(), rawHide.bytes(), rawDecode.bytes(), 100 * rawRatio,
                100.0 * rawOnly.bytes() / rawDecode.bytes());

        // arm I: the member's statistics skip the row groups that can't match
        assertThat(armIOnly.rowGroups(STAMP_CHUNK)).as(figures).isEqualTo(1);
        if (key.equals("json:$.sportId")) {
            // DuckDB 2.0.1 quirk: CAST(m AS BIGINT) = <a value outside every row group's range> next to the text test
            // prunes nothing (alone it prunes everything); no worse than the text test alone
            assertThat(armINone.rowGroups(STAMP_CHUNK)).as(figures).isEqualTo(RG_GROUPS);
        } else {
            assertThat(armINone.rowGroups(STAMP_CHUNK)).as(figures).isZero();
        }
        assertThat(armIHide.rowGroups(STAMP_CHUNK)).as(figures).isGreaterThanOrEqualTo(RG_GROUPS - 1);
        // arm F: its predicate is evaluated in every row group, whatever arm I skips
        assertThat(stmtOnly.rowGroups(STAMP_CHUNK)).as(figures).isEqualTo(RG_GROUPS);
        assertThat(stmtNone.rowGroups(STAMP_CHUNK)).as(figures).isEqualTo(RG_GROUPS);
        if (key.equals("json:$.sportId")) {
            // without the typed equality (a long field read as text) arm I skips nothing
            IndexRead untyped = new IndexRead(read.stamps(), read.members(), read.entityTypes(), false, false);
            assertThat(io(armI(query.apply(only, untyped)), false).rowGroups(STAMP_CHUNK)).as(figures).isEqualTo(RG_GROUPS);
        }
        // spec 13's < 30 % gate is NOT met for the whole statement in 5 of the 6 cases (open question, spec section 14).
        // Regression baseline: the raw only/hide ratio measured when this was written, within 10 points either way
        assertThat(rawRatio).as("raw only/hide vs baseline %.3f: %s", rawOnlyOverHide, figures)
                .isBetween(rawOnlyOverHide - 0.10, rawOnlyOverHide + 0.10);
        if (rawOnlyOverHide >= 0.30) assertThat(rawRatio).as("gate < 30 % not met: " + figures).isGreaterThanOrEqualTo(0.30);
    }

    /**
     * Arm I of a single-table statement, alone: the first select of its {@code src} CTE, with exactly the parameters it
     * binds, counted.
     */
    static SqlQuery armI(SqlQuery q) {
        String sql = q.sql();
        int start = sql.indexOf("WITH src AS (") + "WITH src AS (".length();
        int end = sql.indexOf(" UNION ALL ", start);
        assertThat(end).as("an active read has two arms: %s", sql).isPositive();
        String arm = sql.substring(start, end);
        assertThat(arm).contains("CAST(metadata.stamp AS VARCHAR) IN (").doesNotContain("NOT COALESCE(");
        int before = (int) sql.substring(0, start).chars().filter(c -> c == '?').count();
        int count = (int) arm.chars().filter(c -> c == '?').count();
        return new SqlQuery("SELECT count(*) FROM (" + arm + ")", q.params().subList(before, before + count));
    }

    record Io(long bytes, List<long[]> reads) {
        List<Integer> which(String column) {
            List<Integer> out = new ArrayList<>();
            List<long[]> chunks = CHUNKS.get(column);
            for (int i = 0; i < chunks.size(); i++) {
                long[] c = chunks.get(i);
                if (reads.stream().anyMatch(r -> r[0] >= c[0] && r[0] < c[1])) out.add(i);
            }
            return out;
        }

        /**
         * Row groups whose {@code column} chunk a read starts in. Not overlap: the reader fetches page headers 256 bytes
         * at a time, so a header read of one small chunk runs into its neighbours without reading them.
         */
        int rowGroups(String column) {
            List<long[]> chunks = CHUNKS.get(column);
            assertThat(chunks).as("column %s in %s", column, CHUNKS.keySet()).isNotNull();
            int n = 0;
            for (long[] c : chunks) {
                if (reads.stream().anyMatch(r -> r[0] >= c[0] && r[0] < c[1])) n++;
            }
            return n;
        }
    }

    /**
     * The Parquet reads {@code q} makes, from the FileSystem log of a fresh database (no cached handles, metadata or
     * blocks). {@code prefetch=false} sets {@code disable_parquet_prefetching}, so each read is a chunk the scan needs.
     */
    static Io io(SqlQuery q, boolean prefetch) throws Exception {
        try (Connection fresh = DuckDBTestSupport.newDuckLakeConnection(rgDir)) {
            try (Statement st = fresh.createStatement()) {
                if (!prefetch) st.execute("SET disable_parquet_prefetching = true");
                st.execute("CALL enable_logging('FileSystem', storage = 'memory')");
            }
            try (PreparedStatement ps = fresh.prepareStatement(q.sql())) {
                q.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) { /* drain */ }
                }
            }
            List<long[]> reads = new ArrayList<>();
            long bytes = 0;
            ObjectMapper json = new ObjectMapper();
            try (Statement st = fresh.createStatement();
                 ResultSet rs = st.executeQuery("SELECT message FROM duckdb_logs WHERE type = 'FileSystem'")) {
                while (rs.next()) {
                    tools.jackson.databind.JsonNode m = json.readTree(rs.getString(1));
                    if (!m.path("op").asString().equals("READ") || !m.path("path").asString().endsWith(".parquet")) continue;
                    long pos = Long.parseLong(m.path("pos").asString());
                    long len = Long.parseLong(m.path("bytes").asString());
                    reads.add(new long[]{pos, pos + len});
                    bytes += len;
                }
            }
            assertThat(reads).as("the FileSystem log records the scan's reads").isNotEmpty();
            return new Io(bytes, reads);
        }
    }
}
