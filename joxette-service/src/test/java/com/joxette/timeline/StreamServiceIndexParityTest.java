package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.MessageIndexer;
import com.joxette.index.ParsedValue;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.recording.WriteBatch;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.HeadersHelper;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Spec 13 parity, end to end on a real DuckLake catalog with inlining off (Parquet, shredded VARIANT): rows recorded by
 * the production writers under an older plan, under today's plan and before the feature (NULL metadata), plus a scrubbed
 * row, answer every timeline read identically with {@code read-enabled} true and false. The registry is loaded by the
 * production {@link StampRegistryLoader} from the catalog.
 */
@org.junit.jupiter.api.extension.ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamServiceIndexParityTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = T0.plusSeconds(120);
    static final String TOPIC = "feed";
    static final MatcherConfig ORDER_ID = new MatcherConfig(null, IdSource.VALUE, "$.orderId");
    static final MatcherConfig PAYMENT_ID = new MatcherConfig(null, IdSource.VALUE, "$.paymentId");
    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig REGION = new IndexedFieldConfig("region", IdSource.HEADER, "x-region", IndexedFieldType.STRING);
    static final IndexedFieldConfig QTY = new IndexedFieldConfig("qty", IdSource.VALUE, "$.qty", IndexedFieldType.LONG);
    /** acct's only (R1): no stamp has both it and feed's qty, so one of the two is left to decode. */
    static final IndexedFieldConfig AMOUNT = new IndexedFieldConfig("amount", IdSource.VALUE, "$.amount", IndexedFieldType.LONG);
    static final IndexedFieldConfig KEY_TEXT = new IndexedFieldConfig("keyText", IdSource.KEY, null, IndexedFieldType.STRING);
    /** Yesterday's plan: order only, status only. */
    static final TopicIndexPlan V1 = TopicIndexPlan.build(TOPIC,
            List.of(new TopicIndexPlan.EntityRule("order", List.of(ORDER_ID))), List.of(STATUS));
    /** Today's plan. */
    static final TopicIndexPlan V2 = TopicIndexPlan.build(TOPIC,
            List.of(new TopicIndexPlan.EntityRule("order", List.of(ORDER_ID)),
                    new TopicIndexPlan.EntityRule("payment", List.of(PAYMENT_ID))),
            List.of(STATUS, REGION, QTY, KEY_TEXT));
    static final MessageIndexer INDEXER = new MessageIndexer(new EntityIdExtractor());

    /**
     * A second topic with its own fields and a reverted config: R1 {account, order} → R2 {order} → R1 again. The
     * registry keeps R1's first use (ON CONFLICT DO NOTHING), so R2 looks newest; the live router routes R1.
     */
    static final String ACCT = "acct";
    static final TopicIndexPlan R1 = TopicIndexPlan.build(ACCT,
            List.of(new TopicIndexPlan.EntityRule("account", List.of(new MatcherConfig(null, IdSource.VALUE, "$.accountId"))),
                    new TopicIndexPlan.EntityRule("order", List.of(ORDER_ID))),
            List.of(STATUS, AMOUNT));
    static final TopicIndexPlan R2 = TopicIndexPlan.build(ACCT, List.of(new TopicIndexPlan.EntityRule("order", List.of(ORDER_ID))),
            List.of(STATUS));
    /** The live router's config per topic. */
    static final Map<String, TopicIndexPlan> TODAY = Map.of(TOPIC, V2, ACCT, R1);
    static final List<Msg> ACCT_UNDER_R1 = List.of(
            new Msg(0, 0, "a0", "{\"accountId\":\"a1\",\"orderId\":\"o1\",\"status\":\"LIVE\",\"amount\":5}", null),
            new Msg(1, 0, "a1", "{\"orderId\":\"o9\",\"status\":\"OPEN\",\"amount\":7}", null));
    static final List<Msg> ACCT_UNDER_R2 = List.of(
            new Msg(2, 0, "a2", "{\"accountId\":\"a1\",\"orderId\":\"o2\",\"status\":\"LIVE\"}", null),
            new Msg(3, 0, "a3", "{\"accountId\":\"a2\",\"status\":\"VOID\"}", null));

    @TempDir Path dir;
    Connection conn;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;

    record Msg(long offset, int partition, String key, String value, String region) {}

    /** Yesterday: every message with a payment id also has an order id (the plans agree on its first route). */
    static final List<Msg> BEFORE_FEATURE = List.of(
            new Msg(0, 0, "k0", "{\"orderId\":\"o1\",\"status\":\"LIVE\",\"qty\":5}", "eu"),
            new Msg(1, 1, "k1", "{\"orderId\":\"o2\",\"status\":\"OPEN\"}", null));
    static final List<Msg> UNDER_V1 = List.of(
            new Msg(2, 0, "k2", "{\"orderId\":\"o1\",\"paymentId\":\"p1\",\"status\":\"LIVE\",\"qty\":5}", "eu"),
            new Msg(3, 1, "k3", "{\"orderId\":\"o3\",\"status\":\"VOID\",\"qty\":7}", "us"),
            new Msg(4, 0, "k4", "{\"status\":\"OPEN\"}", null));
    static final List<Msg> UNDER_V2 = List.of(
            new Msg(5, 0, "k5", "{\"orderId\":\"o1\",\"paymentId\":\"p1\",\"status\":\"LIVE\",\"qty\":5}", "eu"),
            new Msg(6, 1, "k3", "{\"paymentId\":\"p2\",\"status\":\"OPEN\",\"qty\":9}", "us"),
            new Msg(7, 0, "k7", "{\"orderId\":\"o2\",\"status\":{\"nested\":1},\"qty\":\"12\"}", "eu"),   // skipped fields
            new Msg(8, 1, "k8", "{\"orderId\":\"o3\",\"status\":\"LIVE\",\"qty\":7}", null),
            new Msg(9, 0, "k9", "not json", "us"),
            new Msg(10, 1, "k1", "{\"orderId\":\"o4\",\"paymentId\":\"p1\",\"status\":\"\",\"qty\":0}", "eu"),
            new Msg(11, 0, "k1", "{\"orderId\":\"o5\",\"status\":\"VOID\"}", "us"));   // scrubbed below

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        HeadersHelper.registerMacros(conn);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_payment", "VARIANT"));
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_acct", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_account", "VARIANT"));
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('feed', 'both', false), ('acct', 'both', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 16), ('payment', 16),"
                    + " ('account', 16)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic, mode) VALUES ('order', 'feed', 'both'),"
                    + " ('payment', 'feed', 'both'), ('account', 'acct', 'both'), ('order', 'acct', 'both')");
        }
        register(V1, T0.minusSeconds(3600));
        register(V2, T0.minusSeconds(60));
        register(R1, T0.minusSeconds(3600));
        register(R2, T0.minusSeconds(60));   // the revert to R1 keeps R1's first use: R2 looks newest
        fields(V2);
        fields(R1);
        write(BEFORE_FEATURE, V1, false);
        write(UNDER_V1, V1, true);
        write(UNDER_V2, V2, true);
        write(ACCT_UNDER_R1, R1, true);
        write(ACCT_UNDER_R2, R2, true);
        // an entity delete's scrub: the general row's metadata is NULL, its entity row is gone
        try (Statement st = conn.createStatement()) {
            st.execute("UPDATE lake.main.general_feed SET metadata = NULL, ix_stamp = NULL WHERE kafka_offset = 11");
            st.execute("DELETE FROM lake.main.entity_order WHERE topic = 'feed' AND kafka_offset = 11");
        }
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(20), 4);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (executor != null) executor.close();
        if (executorBase != null) executorBase.close();
        conn.close();
    }

    void fields(TopicIndexPlan plan) throws Exception {
        int ordinal = 0;
        for (IndexedFieldConfig f : plan.fields()) {
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO topic_indexed_fields (topic, name, ordinal, source,"
                    + " expression, type) VALUES (?, ?, ?, ?, ?, ?)")) {
                ps.setString(1, plan.topic());
                ps.setString(2, f.name());
                ps.setInt(3, ordinal++);
                ps.setString(4, f.source().name().toLowerCase());
                ps.setString(5, f.expression());
                ps.setString(6, f.type().name().toLowerCase());
                ps.executeUpdate();
            }
        }
    }

    void register(TopicIndexPlan plan, Instant firstUsed) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO metadata_index_stamps (stamp, topic, config, first_used_at) VALUES (?, ?, ?, ?)")) {
            ps.setString(1, plan.stamp());
            ps.setString(2, plan.topic());
            ps.setString(3, plan.canonicalConfig());
            ps.setTimestamp(4, Timestamp.from(firstUsed));
            ps.executeUpdate();
        }
    }

    static KafkaMessage message(String topic, Msg m) {
        List<KafkaMessage.Header> headers = m.region() == null ? List.of()
                : List.of(new KafkaMessage.Header("x-region", m.region().getBytes(StandardCharsets.UTF_8)));
        return new KafkaMessage(topic, m.partition(), m.offset(), T0.plusSeconds(m.offset() * 7).toEpochMilli(), m.key(),
                m.value().getBytes(StandardCharsets.UTF_8), headers);
    }

    static MessageIndexer.Evaluation evaluate(KafkaMessage m, TopicIndexPlan plan, boolean withMetadata) {
        return INDEXER.evaluate(m, new ParsedValue(m.value()), plan, JoxetteProperties.Index.ConflictCheck.OFF, 1,
                withMetadata, null);
    }

    static List<EntityRoute> routes(KafkaMessage m, TopicIndexPlan plan, MessageIndexer.Evaluation ev) {
        List<EntityRoute> out = new ArrayList<>();
        for (TopicIndexPlan.EntityRule rule : plan.entities()) {
            MessageIndexer.Winner w = ev.winners().get(rule.entityType());
            if (w != null) {
                out.add(new EntityRoute(rule.entityType(), w.id(), MessageRouter.computeBucket(rule.entityType(), w.id(), 16),
                        null, plan.topic()));
            }
        }
        return out;
    }

    /** One batch through the production writers: general rows, then entity rows, with metadata or (pre-feature) without. */
    void write(List<Msg> msgs, TopicIndexPlan plan, boolean indexed) throws Exception {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        List<IndexedMetadata> metadata = new ArrayList<>();
        List<WriteBatch.EntityWriteItem> items = new ArrayList<>();
        List<String> types = new ArrayList<>();
        for (Msg msg : msgs) {
            KafkaMessage m = message(plan.topic(), msg);
            MessageIndexer.Evaluation ev = evaluate(m, plan, indexed);
            RecordHeaders headers = new RecordHeaders();
            for (KafkaMessage.Header h : m.headers()) headers.add(h.key(), h.value());
            records.add(new ConsumerRecord<>(plan.topic(), m.partition(), m.offset(), m.timestampMs(), TimestampType.CREATE_TIME,
                    m.key().length(), m.value().length, m.key(), m.value(), headers, Optional.empty()));
            metadata.add(indexed ? ev.metadata() : null);
            types.add(null);
            List<EntityRoute> r = routes(m, plan, ev);
            if (!r.isEmpty()) items.add(new WriteBatch.EntityWriteItem(r, m, indexed ? ev.metadata() : null));
        }
        try (CassetteBatchWriter general = new CassetteBatchWriter(plan.topic(), conn);
             EntityCassetteBatchWriter entity = new EntityCassetteBatchWriter(conn)) {
            if (indexed) {
                general.writeBatch(records, types, metadata, plan.schema());
                entity.writeBatch(items, plan.schema());
            } else {
                general.writeBatch(records, types);
                entity.writeBatch(items);
            }
        }
    }

    /** Today's router ({@link #TODAY}) for the attributor. */
    static MessageRouter router() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenAnswer(inv -> {
            KafkaMessage m = inv.getArgument(0);
            TopicIndexPlan plan = TODAY.get(m.topic());
            return routes(m, plan, evaluate(m, plan, false));
        });
        return router;
    }

    /** The live router's types per topic, as {@code MessageRouter.routedEntityTypes} gives them. */
    static java.util.Set<String> todaysTypes(String topic) {
        TopicIndexPlan plan = TODAY.get(topic);
        return plan == null ? java.util.Set.of() : java.util.Set.copyOf(plan.entityTypes());
    }

    StampRegistry registry() {
        return new StampRegistry(new StampRegistryLoader(executor));
    }

    StreamService service(boolean readEnabled) {
        StreamSql sql = new StreamSql();
        return new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router()), executor,
                new IndexReadResolver(registry(), () -> readEnabled, StreamServiceIndexParityTest::todaysTypes));
    }

    static StreamQuery q(String topics, String entity, String lanes, String colour, String[] filters, String[] dims) {
        return StreamQuery.of(topics, entity, null, lanes, colour, filters, null, dims, T0, T1);
    }

    static String[] f(String... filters) {
        return filters;
    }

    static Stream<Arguments> queries() {
        return Stream.of(
                Arguments.of("json lanes", q(TOPIC, null, "json:$.status", null, null, null)),
                Arguments.of("json lanes, header colour", q(TOPIC, null, "json:$.status", "header:x-region", null, null)),
                Arguments.of("long colour, only json", q(TOPIC, null, "partition", "json:$.qty", f("only:json:$.status:LIVE"), null)),
                Arguments.of("hide key, hide entity", q(TOPIC, null, "json:$.status", null, f("hide:entity:order:o1", "hide:key:k3"), null)),
                Arguments.of("only key", q(TOPIC, null, "partition", "json:$.status", f("only:key:k1", "only:key:k3"), null)),
                Arguments.of("only entity, (none)", q(TOPIC, null, "json:$.status", null,
                        f("only:entity:payment:p1", "only:entity:order:(none)", "only:entity:order:o4"), null)),
                Arguments.of("only (none) value, hide header", q(TOPIC, null, "json:$.qty", null,
                        f("only:json:$.status:(none)", "only:json:$.status:OPEN", "hide:header:x-region:us"), null)),
                Arguments.of("only payment (none)", q(TOPIC, null, "partition", "header:x-region", f("only:entity:payment:(none)"), null)),
                Arguments.of("dims, routed dim", q(TOPIC, null, "json:$.status", null, null,
                        f("entity:payment:p1", "json:$.status:LIVE", "header:x-region:eu"))),
                Arguments.of("entity lanes, json colour", q(TOPIC, null, "entity:order", "json:$.status", f("hide:key:k5"), null)),
                Arguments.of("entity source, json lanes", q(null, "order:o1", "json:$.status", "header:x-region", null, null)),
                Arguments.of("attribution only", q(TOPIC, null, "partition", null, null, null)),
                // two topics, different fields and stamps; acct's config was reverted
                Arguments.of("two topics, json lanes", q("feed,acct", null, "json:$.status", "json:$.qty", null, null)),
                Arguments.of("two topics, attribution, dims", q("feed,acct", null, "topic", null, null,
                        f("entity:account:a1", "entity:order:o1"))),
                // qty only in feed's V2, amount only in acct's R1: the second is left to decode
                Arguments.of("two topics, disjoint fields", q("feed,acct", null, "json:$.qty", "json:$.amount",
                        f("only:json:$.amount:5", "only:json:$.amount:(none)"), null)),
                Arguments.of("two topics, entity filters", q("feed,acct", null, "json:$.status", null,
                        f("only:entity:order:o1", "only:entity:order:o2", "hide:json:$.status:VOID"), null)),
                Arguments.of("two topics, account (none)", q("feed,acct", null, "partition", null,
                        f("only:entity:account:(none)"), null)),
                Arguments.of("reverted topic alone", q(ACCT, null, "partition", "json:$.status", null, f("entity:account:a1"))));
    }

    static final List<StreamFind> FINDS = Stream.of(null, "json:$.status:LIVE", "json:$.qty:7", "key:k3", "entity:o1",
            "entity:p1", "entity:o5", "text:LIVE").map(StreamFind::parse).toList();

    @ParameterizedTest(name = "{0}")
    @MethodSource("queries")
    void everyTimelineRead_answersAlike_withReadsOnAndOff(String name, StreamQuery query) {
        StreamService on = service(true);
        StreamService off = service(false);

        assertThat(on.density(query, 10)).as("density").isEqualTo(off.density(query, 10));
        for (StreamFind find : FINDS) {
            assertThat(allPages(on, query, find)).as("events, find %s", find).isEqualTo(allPages(off, query, find));
        }
        for (StreamDimension dim : List.of(new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                new StreamDimension(StreamDimension.Kind.HEADER, "x-region"), new StreamDimension(StreamDimension.Kind.KEY, null),
                new StreamDimension(StreamDimension.Kind.JSON, "$.qty"))) {
            if (query.source() instanceof StreamSource.Entity) continue;
            assertThat(on.values(query.source(), dim, query.filters(), null, 50, T0, T1)).as("values %s", dim)
                    .isEqualTo(off.values(query.source(), dim, query.filters(), null, 50, T0, T1));
        }
    }

    /** Every page of 2, resumed from each page's cursor. */
    static List<StreamEvent> allPages(StreamService service, StreamQuery query, StreamFind find) {
        List<StreamEvent> out = new ArrayList<>();
        String cursor = null;
        for (int guard = 0; guard < 50; guard++) {
            StreamEventPage page = service.events(query, 2, cursor, find);
            out.addAll(page.events());
            if (!page.hasMore()) return out;
            cursor = page.cursor();
        }
        throw new AssertionError("paging did not end");
    }

    /** The parity above is not vacuous: the reads really use the index, the rows really sit in Parquet. */
    @Test
    void theIndexIsReallyRead_fromParquet() throws Exception {
        assertThat(DuckDBTestSupport.dataFileCount(conn, "general_feed")).isPositive();
        StampRegistry.Snapshot snapshot = registry().current();
        assertThat(snapshot.variantTables()).contains("general_feed", "general_acct", "entity_order", "entity_payment");
        assertThat(snapshot.byStamp()).containsOnlyKeys(V1.stamp(), V2.stamp(), R1.stamp(), R2.stamp());

        IndexReadResolver resolver = new IndexReadResolver(registry(), () -> true, StreamServiceIndexParityTest::todaysTypes);
        StreamCatalog catalog = new StreamCatalog(executor, new StreamSql());
        StreamQuery status = q(TOPIC, null, "json:$.status", null, f("only:entity:payment:p1"), null);
        IndexRead read = resolver.density(catalog.resolve(status), status);
        assertThat(read.active()).isTrue();
        // the entity filter stays an entity-table probe: it neither narrows S nor reads metadata.entities
        assertThat(read.stamps()).containsExactlyInAnyOrder(V1.stamp(), V2.stamp());
        assertThat(read.entityTypes()).isEmpty();
        // a candidate that would empty S is left to decode: amount's stamps (R1) share none with qty's (V2)
        StreamQuery disjoint = q("feed,acct", null, "json:$.qty", "json:$.amount", null, null);
        IndexRead disjointRead = resolver.density(catalog.resolve(disjoint), disjoint);
        assertThat(disjointRead.stamps()).containsExactly(V2.stamp());
        assertThat(disjointRead.members()).containsOnlyKeys(new StreamDimension(StreamDimension.Kind.JSON, "$.qty"));
        StreamQuery plain = q(TOPIC, null, "json:$.status", null, null, null);
        assertThat(resolver.density(catalog.resolve(plain), plain).stamps()).containsExactlyInAnyOrder(V1.stamp(), V2.stamp());

        // attribution from metadata: the V2 row with only a payment id, the scrubbed row by the router
        List<StreamEvent> events = allPages(service(true), q(TOPIC, null, "partition", null, null, null), null);
        assertThat(events).filteredOn(e -> e.offset() == 6).singleElement()
                .extracting(e -> e.entity().type() + ":" + e.entity().id()).isEqualTo("payment:p2");
        assertThat(events).filteredOn(e -> e.offset() == 11).singleElement()
                .extracting(e -> e.entity().type() + ":" + e.entity().id()).isEqualTo("order:o5");
        assertThat(events).filteredOn(e -> e.offset() == 4).singleElement().extracting(StreamEvent::entity).isNull();

        // the reverted topic: R1's rows may attribute from metadata, R2's (newest by first use) may not
        assertThat(resolver.attribution(List.of(TOPIC, ACCT)).byStamp()).containsOnlyKeys(V2.stamp(), R1.stamp());
        List<StreamEvent> acct = allPages(service(true), q(ACCT, null, "partition", null, null, null), null);
        assertThat(acct).extracting(e -> e.entity() == null ? null : e.entity().type() + ":" + e.entity().id())
                .containsExactly("account:a1", "order:o9", "account:a1", "account:a2");
    }

    @Test
    void metadataJson_readsStampAndEntities() {
        assertThat(MetadataJson.parse("{\"entities\":{\"order\":\"o1\",\"payment\":null},\"stamp\":\"" + V2.stamp() + "\"}"))
                .isEqualTo(new MetadataJson.Parsed(V2.stamp(), Map.of("order", "o1")));
        assertThat(MetadataJson.parse("not json")).isNull();
        assertThat(MetadataJson.parse(null)).isNull();
        assertThat(MetadataJson.entities("{\"b\":\"2\",\"a\":\"1\"}").keySet()).containsExactly("a", "b");
        assertThat(MetadataJson.entities("[1]")).isEmpty();
    }
}
