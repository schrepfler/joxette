package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.MessageIndexer;
import com.joxette.index.ParsedValue;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** StreamService with an {@link IndexReadResolver}: event attribution from metadata, and nothing changes when reads are off. */
@org.junit.jupiter.api.extension.ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamServiceIndexTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    /** Types sort fixture < market: the router's (and metadata's) first type. */
    static final TopicIndexPlan PLAN = TopicIndexPlan.build("feed",
            List.of(new TopicIndexPlan.EntityRule("fixture", List.of(new MatcherConfig(null, IdSource.VALUE, "$.id"))),
                    new TopicIndexPlan.EntityRule("market", List.of(new MatcherConfig(null, IdSource.VALUE, "$.marketId")))),
            List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
    static final MessageIndexer INDEXER = new MessageIndexer(new EntityIdExtractor());

    Connection shared;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;
    AtomicInteger loads = new AtomicInteger();

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 4);
        DuckDBTestSupport.createGeneralCassetteTable(shared, "feed");
        DuckDBTestSupport.variantMetadata(shared, "lake.main.general_feed");
        DuckDBTestSupport.createEntityTable(shared, "fixture");
        DuckDBTestSupport.createEntityTable(shared, "market");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('feed', 'both', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('fixture', 16), ('market', 16)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic, mode) VALUES ('fixture', 'feed', 'both'),"
                    + " ('market', 'feed', 'both')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        shared.close();
    }

    static KafkaMessage message(long offset, String json) {
        return new KafkaMessage("feed", 0, offset, T0.plusSeconds(offset).toEpochMilli(), "k" + offset,
                json.getBytes(StandardCharsets.UTF_8), List.of());
    }

    /** The router's routes for today's config: PLAN, through the recorder's own evaluation. */
    static List<EntityRoute> routes(KafkaMessage m) {
        MessageIndexer.Evaluation ev = INDEXER.evaluate(m, new ParsedValue(m.value()), PLAN,
                JoxetteProperties.Index.ConflictCheck.OFF, 1, false, null);
        List<EntityRoute> out = new ArrayList<>();
        for (TopicIndexPlan.EntityRule rule : PLAN.entities()) {
            MessageIndexer.Winner w = ev.winners().get(rule.entityType());
            if (w != null) out.add(new EntityRoute(rule.entityType(), w.id(), 0, null, "feed"));
        }
        return out;
    }

    /** A general row as the recorder writes it: metadata from the indexer (or {@code metadata} verbatim, or NULL). */
    void row(long offset, String json, boolean indexed) throws Exception {
        KafkaMessage m = message(offset, json);
        String md = indexed ? INDEXER.evaluate(m, new ParsedValue(m.value()), PLAN, JoxetteProperties.Index.ConflictCheck.OFF,
                1, true, null).metadata().json() : null;
        DuckDBTestSupport.insertIndexedRow(shared, "feed", 0, offset, T0.plusSeconds(offset), "k" + offset, json, null, null,
                md, PLAN.schema());
    }

    StreamService service(boolean readEnabled, MessageRouter router) {
        StampRegistry registry = new StampRegistry(() -> {
            loads.incrementAndGet();
            return new StampRegistry.Snapshot(Map.of(PLAN.stamp(), TopicIndexPlan.parseCanonical(PLAN.canonicalConfig())),
                    Map.of("feed", List.of(PLAN.stamp())), Map.of("feed", PLAN.fields()), Set.of("general_feed"));
        });
        StreamSql sql = new StreamSql();
        return new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router), executor,
                new IndexReadResolver(registry, () -> readEnabled));
    }

    static MessageRouter realRouter() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenAnswer(inv -> routes(inv.getArgument(0)));
        return router;
    }

    static StreamQuery q(String lanes, String[] filters, String[] dims) {
        return StreamQuery.of("feed", null, null, lanes, null, filters, null, dims, T0, T0.plusSeconds(60));
    }

    @ParameterizedTest(name = "read-enabled={0}")
    @ValueSource(booleans = {true, false})
    void attribution_comesFromMetadataWhenTheStampIsKnown(boolean readEnabled) throws Exception {
        String schema = "{\"entities\":{\"fixture\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
        String md = "{\"entities\":{\"fixture\":\"f-meta\"},\"stamp\":\"" + PLAN.stamp() + "\"}";
        String unknown = "{\"entities\":{\"fixture\":\"f-meta\"},\"stamp\":\"ffffffffffffffff\"}";
        DuckDBTestSupport.insertIndexedRow(shared, "feed", 0, 1, T0.plusSeconds(1), "k1", "{\"id\":\"x\"}", null, null, md, schema);
        DuckDBTestSupport.insertIndexedRow(shared, "feed", 0, 2, T0.plusSeconds(2), "k2", "{\"id\":\"x\"}", null, null, null, schema);
        DuckDBTestSupport.insertIndexedRow(shared, "feed", 0, 3, T0.plusSeconds(3), "k3", "{\"id\":\"x\"}", null, null, unknown, schema);
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(new EntityRoute("fixture", "f-router", 0, null, "feed")));

        StreamEventPage page = service(readEnabled, router).events(q("partition", null, null), 10, null, null);

        assertThat(page.events()).extracting(e -> e.entity().id())
                .containsExactly(readEnabled ? "f-meta" : "f-router", "f-router", "f-router");
    }

    /** A row indexed before a type was mapped (its stamp routes fixture only) is judged by the router, as today. */
    @Test
    void aStampWithoutEveryRoutedType_fallsBackToTheRouter() throws Exception {
        TopicIndexPlan older = TopicIndexPlan.build("feed", List.of(PLAN.entities().getFirst()), List.of());
        KafkaMessage m = message(1, "{\"id\":\"f1\",\"marketId\":\"m1\"}");
        String md = INDEXER.evaluate(m, new ParsedValue(m.value()), older, JoxetteProperties.Index.ConflictCheck.OFF, 1, true,
                null).metadata().json();
        DuckDBTestSupport.insertIndexedRow(shared, "feed", 0, 1, T0.plusSeconds(1), "k1", "{\"id\":\"f1\",\"marketId\":\"m1\"}",
                null, null, md, older.schema());
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(new EntityRoute("fixture", "f-router", 0, null, "feed"),
                new EntityRoute("market", "m1", 0, null, "feed")));
        StampRegistry registry = new StampRegistry(() -> new StampRegistry.Snapshot(
                Map.of(PLAN.stamp(), TopicIndexPlan.parseCanonical(PLAN.canonicalConfig()),
                       older.stamp(), TopicIndexPlan.parseCanonical(older.canonicalConfig())),
                Map.of("feed", List.of(PLAN.stamp(), older.stamp())), Map.of("feed", PLAN.fields()), Set.of("general_feed")));
        StreamSql sql = new StreamSql();
        StreamService service = new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router),
                executor, new IndexReadResolver(registry, () -> true));

        StreamEventPage page = service.events(q("partition", null, new String[]{"entity:market:m1"}), 10, null, null);

        assertThat(page.events()).extracting(e -> e.entity().id()).containsExactly("f-router");
        assertThat(page.events()).extracting(StreamEvent::dimmed).containsExactly(false);
    }

    /** Each row is compared with its own topic's types: a topic routing fewer types still answers from metadata. */
    @Test
    void attribution_comparesTheStampWithItsOwnTopic() throws Exception {
        TopicIndexPlan aux = TopicIndexPlan.build("aux", List.of(PLAN.entities().getLast()), List.of());
        DuckDBTestSupport.createGeneralCassetteTable(shared, "aux");
        DuckDBTestSupport.variantMetadata(shared, "lake.main.general_aux");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('aux', 'both', false)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic, mode) VALUES ('market', 'aux', 'both')");
        }
        String json = "{\"marketId\":\"m9\"}";
        KafkaMessage m = new KafkaMessage("aux", 0, 1, T0.plusSeconds(1).toEpochMilli(), "k1", json.getBytes(StandardCharsets.UTF_8),
                List.of());
        String md = INDEXER.evaluate(m, new ParsedValue(m.value()), aux, JoxetteProperties.Index.ConflictCheck.OFF, 1, true, null)
                .metadata().json();
        DuckDBTestSupport.insertIndexedRow(shared, "aux", 0, 1, T0.plusSeconds(1), "k1", json, null, null, md, aux.schema());
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(new EntityRoute("market", "m-router", 0, null, "aux")));
        StampRegistry registry = new StampRegistry(() -> new StampRegistry.Snapshot(
                Map.of(PLAN.stamp(), TopicIndexPlan.parseCanonical(PLAN.canonicalConfig()),
                       aux.stamp(), TopicIndexPlan.parseCanonical(aux.canonicalConfig())),
                Map.of("feed", List.of(PLAN.stamp()), "aux", List.of(aux.stamp())), Map.of(), Set.of("general_feed", "general_aux")));
        StreamSql sql = new StreamSql();
        StreamService service = new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router),
                executor, new IndexReadResolver(registry, () -> true));

        StreamEventPage page = service.events(StreamQuery.of("feed,aux", null, null, "topic", null, null, null, T0,
                T0.plusSeconds(60)), 10, null, null);

        assertThat(page.events()).extracting(e -> e.entity().id()).containsExactly("m9");
    }

    /**
     * Under one config, attribution and routed dim chips read from metadata agree with {@link EntityAttributor}, including
     * the first type in the router's order, a message no matcher matches, and a scrubbed (NULL) row that falls back.
     */
    @Test
    void attributionFromMetadata_matchesTheAttributor_underTheSameConfig() throws Exception {
        row(1, "{\"id\":\"f1\",\"marketId\":\"m1\",\"status\":\"LIVE\"}", true);   // both types: fixture first
        row(2, "{\"marketId\":\"m2\",\"status\":\"OPEN\"}", true);                  // only the second type
        row(3, "{\"status\":\"VOID\"}", true);                                     // no matcher matches
        row(4, "{\"id\":\"f4\",\"marketId\":\"m1\"}", false);                       // scrubbed: NULL metadata
        row(5, "not json", true);
        String[] dims = {"entity:market:m1"};

        List<StreamQuery> queries = List.of(q("partition", null, null), q("partition", null, dims),
                q("json:$.status", new String[]{"hide:json:$.status:VOID"}, dims));
        for (StreamQuery query : queries) {
            StreamEventPage on = service(true, realRouter()).events(query, 10, null, null);
            StreamEventPage off = service(false, realRouter()).events(query, 10, null, null);
            assertThat(on).isEqualTo(off);
        }
        StreamEventPage page = service(true, realRouter()).events(q("partition", null, dims), 10, null, null);
        assertThat(page.events()).extracting(e -> e.entity() == null ? null : e.entity().type() + ":" + e.entity().id())
                .containsExactly("fixture:f1", "market:m2", null, "fixture:f4", null);
        assertThat(page.events()).extracting(StreamEvent::dimmed).containsExactly(false, true, true, false, true);
    }

    @Test
    void attributionFromMetadata_readsNoValueForIndexedRows() throws Exception {
        row(1, "{\"id\":\"f1\",\"status\":\"LIVE\"}", true);
        row(2, "{\"id\":\"f2\",\"status\":\"LIVE\"}", false);
        MessageRouter router = realRouter();

        service(true, router).events(q("partition", null, null), 10, null, null);

        // only the scrubbed row needs the router
        verify(router, org.mockito.Mockito.times(1)).resolveEntityRoutes(any());
    }

    /** read-enabled false: the statements are exactly the ones of a service without a resolver, and nothing loads. */
    @Test
    void readsOff_issueTodaysStatements_andNeverLoadTheRegistry() throws Exception {
        row(1, "{\"id\":\"f1\",\"marketId\":\"m1\",\"status\":\"LIVE\"}", true);
        row(2, "{\"status\":\"OPEN\"}", false);
        StreamSql sql = new StreamSql();
        StreamQueryExecutor todayExec = spy(executor);
        StreamService today = new StreamService(new StreamCatalog(todayExec, sql), todayExec, sql,
                new EntityAttributor(realRouter()), todayExec);
        StreamQueryExecutor offExec = spy(executor);
        StampRegistry registry = new StampRegistry(() -> {
            loads.incrementAndGet();
            return StampRegistry.Snapshot.EMPTY;
        });
        StreamService off = new StreamService(new StreamCatalog(offExec, sql), offExec, sql,
                new EntityAttributor(realRouter()), offExec, new IndexReadResolver(registry, () -> false));

        for (StreamService s : List.of(today, off)) {
            StreamQuery filtered = StreamQuery.of("feed", null, null, "json:$.status", "header:x", new String[]{
                    "only:entity:fixture:f1", "hide:key:k9"}, null, new String[]{"entity:market:m1"}, T0, T0.plusSeconds(60));
            s.density(filtered, 10);
            s.density(StreamQuery.of("feed", null, null, "entity:fixture", "json:$.status", null, null, T0, T0.plusSeconds(60)), 10);
            s.events(filtered, 1, null, StreamFind.parse("json:$.status:LIVE"));
            s.events(filtered, 10, null, StreamFind.parse("entity:f1"));
            s.events(q("partition", null, null), 10, null, StreamFind.parse("key:k1"));
            s.values(new StreamSource.Topics(List.of("feed")), new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                    filtered.filters(), null, 10, T0, T0.plusSeconds(60));
        }

        assertThat(statements(offExec)).isEqualTo(statements(todayExec)).isNotEmpty();
        assertThat(loads).hasValue(0);
    }

    @SuppressWarnings("unchecked")
    static List<String> statements(StreamQueryExecutor spied) {
        ArgumentCaptor<SqlQuery> captor = ArgumentCaptor.forClass(SqlQuery.class);
        verify(spied, atLeastOnce()).query(captor.capture(), any(StreamQueryExecutor.RowMapper.class));
        return captor.getAllValues().stream().map(qq -> qq.sql() + " " + qq.params()).toList();
    }
}
