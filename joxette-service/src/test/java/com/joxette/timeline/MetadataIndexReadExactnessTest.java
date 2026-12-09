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
    /** The row-group lake of the pushdown check: inlining off, small row groups. */
    static Path rgDir;

    @BeforeAll
    static void setUp() throws Exception {
        LAKES.put("parquet@2", new Lake("parquet@2", dir.resolve("p2"), 2, false));
        LAKES.put("parquet@3", new Lake("parquet@3", dir.resolve("p3"), 3, false));
        LAKES.put("parquet@4", new Lake("parquet@4", dir.resolve("p4"), 4, false));
        LAKES.put("mixed@4", new Lake("mixed@4", dir.resolve("m4"), 4, true));
        rgDir = java.nio.file.Files.createDirectories(dir.resolve("rg"));
        createRowGroupTable();
    }

    @AfterAll
    static void tearDown() throws Exception {
        for (Lake lake : LAKES.values()) lake.shutdown();
    }

    static StreamQuery q(String lanes, String colour, String... filters) {
        return StreamQuery.of(TOPIC, null, null, lanes, colour, filters.length == 0 ? null : filters, null, T0, T1);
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
                        "only:json:$.inPlay:true", "only:json:$.inPlay:(none)", "hide:entity:fixture:f2"))));
    }

    @ParameterizedTest(name = "{0} density {1}")
    @MethodSource("densityQueries")
    void density_equalsTheDecodedBaseline(Lake lake, String name, StreamQuery query) {
        assertThat(outcome(() -> lake.indexed.density(query, 60))).isEqualTo(outcome(() -> lake.decoded.density(query, 60)));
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
                Arguments.of("entity:market", List.of("only:json:$.state:A"))));
    }

    @ParameterizedTest(name = "{0} values {1} {2}")
    @MethodSource("valuesQueries")
    void values_equalTheDecodedBaseline(Lake lake, String dimension, List<String> rawFilters) {
        StreamDimension dim = dimension.equals("key") ? new StreamDimension(StreamDimension.Kind.KEY, null)
                : StreamDimension.lane(dimension, "dim");
        List<StreamFilter> filters = rawFilters.stream().map(StreamFilter::parse).toList();
        StreamSource src = new StreamSource.Topics(List.of(TOPIC));
        assertThat(outcome(() -> lake.indexed.values(src, dim, filters, null, 50, T0, T1)))
                .isEqualTo(outcome(() -> lake.decoded.values(src, dim, filters, null, 50, T0, T1)));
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
                Arguments.of("fixture lanes", q("entity:fixture", "json:$.state"), null)));
    }

    @ParameterizedTest(name = "{0} events {1} find {3}")
    @MethodSource("eventQueries")
    void events_equalTheDecodedBaseline_pageByPage(Lake lake, String name, StreamQuery query, String find) {
        StreamFind f = StreamFind.parse(find);
        assertThat(outcome(() -> StreamServiceIndexParityTest.allPages(lake.indexed, query, f)))
                .isEqualTo(outcome(() -> StreamServiceIndexParityTest.allPages(lake.decoded, query, f)));
    }

    /**
     * The result, or the request's validation error: before phase 3 nothing routes {@code market}, so its lanes are a
     * 400 on both paths. Any other exception propagates (a 503 must fail the test, not compare equal).
     */
    static Object outcome(java.util.function.Supplier<?> read) {
        try {
            return read.get();
        } catch (com.joxette.api.error.ValidationException e) {
            return "400: " + e.getMessage();
        }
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

        // lanes from the general table are deferred: entity lanes keep the entity-table statements
        StreamQuery lanes = q("entity:fixture", null);
        assertThat(lake.resolver.density(lake.catalog.resolve(lanes), lanes).lanesFromGeneral()).isFalse();
        assertThat(lake.indexed.density(lanes, 60).unattributed()).as("unattributed rows exist").isPositive();

        // entity filters read metadata.entities only where the stamp routes the type
        StreamQuery market = q("partition", null, "only:entity:market:m1");
        IndexRead marketRead = lake.resolver.density(lake.catalog.resolve(market), market);
        if (phase3) {
            assertThat(marketRead.entityTypes()).containsExactly("market");
            assertThat(marketRead.stamps()).containsExactly(lake.stamps.get(1));
        } else {
            assertThat(marketRead.active()).isFalse();
        }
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
    static final int RG_ROWS = 200_000;
    static final int RG_GROUP = 10_000;

    /**
     * One Parquet file of 20 row groups ({@code parquet_row_group_size}, inlining off) whose indexed members are clustered
     * by row group: status {@code S<g>}, sportId {@code <g>}, entities.fixture {@code F<g>} for row group g.
     */
    static void createRowGroupTable() throws Exception {
        try (Connection rg = DuckDBTestSupport.newDuckLakeConnection(rgDir); Statement st = rg.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
            st.execute("CALL lake.set_option('parquet_row_group_size', " + RG_GROUP + ")");
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_rg", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_fixture", "VARIANT"));
            st.execute("INSERT INTO lake.main.general_rg (recorded_at, kafka_offset, kafka_partition, kafka_timestamp,"
                    + " kafka_key, kafka_value, metadata, headers, message_type)"
                    + " SELECT now(), i, 0, TIMESTAMPTZ '2026-12-07 10:00:00+00' + to_microseconds(i), NULL, '{}'::BLOB,"
                    + " from_json('{\"entities\":{\"fixture\":\"F' || (i // " + RG_GROUP + ") || '\"},"
                    + "\"fields\":{\"status\":\"S' || (i // " + RG_GROUP + ") || '\",\"sportId\":' || (i // " + RG_GROUP + ") || '},"
                    + "\"stamp\":\"" + RG_STAMP + "\"}',"
                    + " '{\"entities\":{\"fixture\":\"VARCHAR\"},\"fields\":{\"status\":\"VARCHAR\",\"sportId\":\"BIGINT\"},"
                    + "\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}')::VARIANT,"
                    + " []::STRUCT(key VARCHAR, value VARCHAR)[], NULL FROM range(" + RG_ROWS + ") r(i)");
        }
    }

    static Stream<Arguments> pushdownCases() {
        return Stream.of("density", "values").flatMap(statement -> Stream.of(
                Arguments.of(statement, "json:$.status", "S3", "S99", true),
                Arguments.of(statement, "entity:fixture", "F3", "F99", true),
                // a long member is compared as text (CAST(x AS VARCHAR) = ?, spec 8.1), which BIGINT stats can't prune
                Arguments.of(statement, "json:$.sportId", "3", "99", false)));
    }

    /**
     * Spec 13 / 8.2: an {@code only} filter on an indexed string field or entity, through the arms of the timeline's
     * generated SQL, reaches the Parquet reader and skips row groups. Measured with DuckDB's JSON profiler:
     * {@code io.total_bytes_read} beyond the statement's fixed cost (taken from an {@code only} filter no row group
     * matches) is under 30 % of the {@code hide} control's. {@code rows_scanned} counts the rows the scans emit after
     * their pushed-down filters, so it shows the filter reached the scan, not what was read. A {@code long} field's
     * filter isn't skipped yet: the case pins that, so a change that makes it skip has to update it.
     */
    @ParameterizedTest(name = "{0} only:{1}:{2}")
    @MethodSource("pushdownCases")
    void anOnlyFilterThroughTheArms_skipsRowGroups(String statement, String key, String value, String absent, boolean skips)
            throws Exception {
        IndexRead read = new IndexRead(List.of(RG_STAMP),
                Map.of(StreamDimension.lane("json:$.status", "lanesBy"), IndexRead.fieldMember("status"),
                        StreamDimension.lane("json:$.sportId", "lanesBy"), IndexRead.fieldMember("sportId")),
                List.of("fixture"), false, false);
        ResolvedSource src = ResolvedSource.ofTopics(List.of("rg"), Map.of("rg", false)).withFilterBuckets(Map.of("fixture", 16));
        StreamSql sql = new StreamSql();
        java.util.function.Function<String, SqlQuery> query = filter -> statement.equals("density")
                ? sql.density(src, StreamQuery.of("rg", null, null, "json:$.status", null, new String[]{filter}, null, T0, T1),
                        60, T0, T1, read)
                : sql.values(src, StreamDimension.lane("json:$.status", "dim"), List.of(StreamFilter.parse(filter)), null, 50,
                        T0, T1, read);

        Scan only = scan(query.apply("only:" + key + ":" + value));
        Scan hide = scan(query.apply("hide:" + key + ":" + value));
        Scan fixed = scan(query.apply("only:" + key + ":" + absent));
        System.out.printf("row-group pushdown %s %s: only %s, hide %s, fixed %s%n", statement, key, only, hide, fixed);

        assertThat(fixed.rows()).as("no row matches %s", absent).isZero();
        assertThat(only.rows()).as("the filter reaches the scan").isEqualTo(RG_GROUP);
        assertThat(hide.rows()).isEqualTo(RG_ROWS - RG_GROUP);
        if (skips) {
            assertThat(only.bytes() - fixed.bytes()).as("bytes read beyond the fixed cost: only %s, hide %s, fixed %s",
                    only, hide, fixed).isLessThan((long) ((hide.bytes() - fixed.bytes()) * 0.30));
        } else {
            assertThat(only.bytes()).as("no row group skipped: only %s, hide %s", only, hide).isEqualTo(hide.bytes());
        }
    }

    record Scan(long rows, long bytes) {}

    /** Runs {@code q} with DuckDB's JSON profiling: rows scanned and bytes read over every operator. */
    static Scan scan(SqlQuery q) throws Exception {
        Path out = dir.resolve("profile-" + System.nanoTime() + ".json");
        // a fresh database per statement: no cached file handles, Parquet metadata or file blocks, so io counts this
        // statement's reads (on one long-lived connection io.total_bytes_read repeats earlier statements' figures)
        try (Connection fresh = DuckDBTestSupport.newDuckLakeConnection(rgDir)) {
            try (Statement st = fresh.createStatement()) {
                st.execute("SET enable_profiling = 'json'");
                st.execute("SET profiling_output = '" + out + "'");
                st.execute("SET profiling_mode = 'detailed'");
            }
            try (PreparedStatement ps = fresh.prepareStatement(q.sql())) {
                q.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) { /* drain */ }
                }
            }
        }
        tools.jackson.databind.JsonNode root = new ObjectMapper().readTree(out.toFile());
        long bytes = root.path("io").path("total_bytes_read").asLong(-1);
        assertThat(bytes).as("profile reports io.total_bytes_read").isNotNegative();
        return new Scan(rowsScanned(root), bytes);
    }

    /** Sum of every operator's {@code rows_scanned} (table scans; row groups skipped by statistics aren't scanned). */
    private static long rowsScanned(tools.jackson.databind.JsonNode node) {
        long n = node.path("rows_scanned").asLong(0);
        for (tools.jackson.databind.JsonNode child : node.path("operator")) n += rowsScanned(child);
        for (tools.jackson.databind.JsonNode child : node.path("children")) n += rowsScanned(child);
        return n;
    }
}
