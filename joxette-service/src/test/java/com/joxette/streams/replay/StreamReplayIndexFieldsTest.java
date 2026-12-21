package com.joxette.streams.replay;

import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.recording.WriteBatch;
import com.joxette.replay.CursorSigningKeyTestExtension;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.FlowReplayEngine;
import com.joxette.replay.HeadersHelper;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.PartitionStrategy;
import com.joxette.replay.RouteDecision;
import com.joxette.replay.SolMatchService;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamDefinition;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.replay.StreamReplayServiceTest.CapturingSink;
import com.joxette.streams.replay.StreamReplayServiceTest.FakeClock;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.StampRegistryLoader;
import com.joxette.timeline.StreamQueryExecutor;
import com.sol.parser.SolParser;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A SOL stream that filters on {@code ix_<name>} replays the same entities its preview matches: both load the
 * metadata-index field through {@link StreamSequenceLoader}.
 */
@ExtendWith(CursorSigningKeyTestExtension.class)
class StreamReplayIndexFieldsTest {

    private static final String TOPIC = "feed.a";
    private static final String TYPE = "fixture";
    private static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    private static final IndexedFieldConfig SPORT = new IndexedFieldConfig("sportId", IdSource.VALUE,
            "$.fixture.sportId", IndexedFieldType.LONG);
    private static final String SOL = "match A(a)\nfilter 1 in SEQ.ix_sportId";

    @TempDir Path dir;

    @Test
    void replayAndPreviewSelectTheEntitiesWhoseIndexFieldMatches() throws Exception {
        Connection conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        HeadersHelper.registerMacros(conn);
        DuckDBTestSupport.initSchema(conn);
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        props.getIndex().setEnabled(true);
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_" + TYPE, "VARIANT"));
        }
        ConfigRepository config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertEntityType(TYPE, 16);
        config.upsertTopic(TOPIC, "entity_only", false);
        config.upsertSource(TYPE, TOPIC, "entity_only", List.of(new MatcherConfig("a", IdSource.HEADER, "fixture-id")));
        index.replaceFields(TOPIC, List.of(SPORT));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(),
                new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        router.reload();
        write(conn, router, Map.of("f1", 1, "f2", 2, "f3", 1));

        Connection base = ((DuckDBConnection) conn).duplicate();
        try (StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            StampRegistry stamps = new StampRegistry(new StampRegistryLoader(executor));
            EntityReplayService entities = new EntityReplayService(DSL.using(conn, SQLDialect.DUCKDB), conn, props);
            StreamSequenceLoader loader = new StreamSequenceLoader(entities, executor, stamps, props);
            SolIndexFields indexFields = new SolIndexFields(stamps, config);
            CapturingSink sink = new CapturingSink();
            FlowReplayEngine engine = new FlowReplayEngine(null, null, sink, t -> 1);
            StreamReplayService replay = new StreamReplayService(loader, entities, new ReplayMetadataInjector(),
                    () -> engine, indexFields);

            Instant from = T0.minusSeconds(60);
            Instant to = T0.plusSeconds(60);
            StreamDefinition def = new StreamDefinition("s", "S", TYPE, null, null, SOL, null, List.of(), null, null,
                    T0, T0);
            replay.run(def, new StreamReplayRequest("target", null, PartitionStrategy.DEFAULT, null, from, to, null,
                    null), 1.0, new FakeClock(), p -> {});

            SolMatchService preview = new SolMatchService(entities, loader, indexFields,
                    new SequencePageCache(64L << 20, Ticker.systemTicker()));
            var result = preview.matchAcrossEntities(TYPE, SolParser.parseProgram(SOL), Map.of(),
                    new LoadOptions(from, to, null), 1.0, 100, 10);

            // the filter drops the sequences of sportId 2, so only f1 and f3 keep events
            assertThat(result.examples().stream().filter(e -> !e.events().isEmpty()).map(e -> e.entityId()).toList())
                    .containsExactlyInAnyOrder("f1", "f3");
            assertThat(sink.sent).extracting(s -> s.record().entityId()).containsExactlyInAnyOrder("f1", "f3");
        } finally {
            base.close();
            conn.close();
        }
    }

    /** entity id → sportId; one message each, 1 s apart, routed through the production router and entity writer. */
    private void write(Connection conn, MessageRouter router, Map<String, Integer> sports) throws Exception {
        MessageRouter.RoutingSnapshot routing = router.snapshot();
        List<WriteBatch.EntityWriteItem> items = new ArrayList<>();
        long offset = 0;
        for (Map.Entry<String, Integer> e : new java.util.TreeMap<>(sports).entrySet()) {
            KafkaMessage msg = new KafkaMessage(TOPIC, 0, offset, T0.plusSeconds(offset).toEpochMilli(), "k" + offset,
                    ("{\"fixture\":{\"sportId\":" + e.getValue() + "}}").getBytes(StandardCharsets.UTF_8),
                    List.of(new KafkaMessage.Header("fixture-id", e.getKey().getBytes(StandardCharsets.UTF_8))));
            RouteDecision d = routing.route(msg);
            assertThat(d.entityRoutes()).isNotEmpty();
            items.add(new WriteBatch.EntityWriteItem(d.entityRoutes(), msg, d.metadata()));
            offset++;
        }
        try (EntityCassetteBatchWriter writer = new EntityCassetteBatchWriter(conn)) {
            writer.writeBatch(items, routing.plan(TOPIC).schema());
        }
    }
}
