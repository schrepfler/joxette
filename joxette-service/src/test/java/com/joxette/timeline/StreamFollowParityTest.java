package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.MessageIndexer;
import com.joxette.index.ParsedValue;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The same records delivered live (bus metadata) and read back through history ({@link StreamService#events}) get the
 * same entity attribution and the same dim-chip outcome: C5's reviewer revert (v1 {account, order} → v2 {order} → v1),
 * a row whose trusted metadata disagrees with the router, a record without metadata, with reads on and off.
 */
@org.junit.jupiter.api.extension.ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamFollowParityTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final MessageIndexer INDEXER = new MessageIndexer(new EntityIdExtractor());
    static final TopicIndexPlan.EntityRule ACCOUNT = new TopicIndexPlan.EntityRule("account",
            List.of(new MatcherConfig(null, IdSource.VALUE, "$.accountId")));
    static final TopicIndexPlan.EntityRule ORDER = new TopicIndexPlan.EntityRule("order",
            List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
    static final TopicIndexPlan V1 = TopicIndexPlan.build("feed", List.of(ACCOUNT, ORDER), List.of());
    static final TopicIndexPlan V2 = TopicIndexPlan.build("feed", List.of(ORDER), List.of());

    Connection shared;
    Connection executorBase;
    StreamQueryExecutor executor;
    /** offset → the record as the bus delivers it (metadata only when stored non-NULL). */
    final Map<Long, CassetteRecord> live = new HashMap<>();

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 4);
        DuckDBTestSupport.createGeneralCassetteTable(shared, "feed");
        DuckDBTestSupport.variantMetadata(shared, "lake.main.general_feed");
        DuckDBTestSupport.createEntityTable(shared, "account");
        DuckDBTestSupport.createEntityTable(shared, "order");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('feed', 'both', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('account', 16), ('order', 16)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic, mode) VALUES ('account', 'feed', 'both'),"
                    + " ('order', 'feed', 'both')");
        }
        record(1, "{\"accountId\":\"a1\",\"orderId\":\"o1\"}", V1, null);       // v1, before the change
        record(2, "{\"accountId\":\"a2\",\"orderId\":\"o2\"}", V2, null);       // v2: no longer routes today's types
        record(3, "{\"accountId\":\"a3\",\"orderId\":\"o3\"}", null, null);     // no metadata (scrubbed, index off)
        record(4, "{\"orderId\":\"o4\"}", V1, null);                            // v1 again, after the revert
        record(5, "{\"accountId\":\"a5\",\"orderId\":\"o5\"}", V1,               // trusted metadata the router disagrees with
                "{\"entities\":{\"account\":\"a-meta\",\"order\":\"o-meta\"},\"stamp\":\"" + V1.stamp() + "\"}");
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        shared.close();
    }

    /** Stores the row as the recorder writes it and keeps the bus record with the same metadata. */
    void record(long offset, String json, TopicIndexPlan plan, String metadataOverride) throws Exception {
        KafkaMessage m = new KafkaMessage("feed", 0, offset, T0.plusSeconds(offset).toEpochMilli(), "k" + offset,
                json.getBytes(StandardCharsets.UTF_8), List.of());
        String md = metadataOverride != null ? metadataOverride : plan == null ? null
                : INDEXER.evaluate(m, new ParsedValue(m.value()), plan, JoxetteProperties.Index.ConflictCheck.OFF, 1, true, null)
                        .metadata().json();
        DuckDBTestSupport.insertIndexedRow(shared, "feed", 0, offset, T0.plusSeconds(offset), "k" + offset, json, null, null, md,
                (plan == null ? V1 : plan).schema());
        live.put(offset, new CassetteRecord("feed", 0, offset, T0.plusSeconds(offset), T0.plusSeconds(offset), "k" + offset,
                Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8)), List.of(), null, md));
    }

    /** The live router after the revert: v1's rules, evaluated as the recorder does. */
    static MessageRouter v1Router() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenAnswer(inv -> {
            KafkaMessage m = inv.getArgument(0);
            MessageIndexer.Evaluation ev = INDEXER.evaluate(m, new ParsedValue(m.value()), V1,
                    JoxetteProperties.Index.ConflictCheck.OFF, 1, false, null);
            List<EntityRoute> out = new ArrayList<>();
            for (TopicIndexPlan.EntityRule rule : V1.entities()) {
                MessageIndexer.Winner w = ev.winners().get(rule.entityType());
                if (w != null) out.add(new EntityRoute(rule.entityType(), w.id(), 0, null, "feed"));
            }
            return out;
        });
        return router;
    }

    static String describe(StreamEvent e) {
        return (e.entity() == null ? "-" : e.entity().type() + ":" + e.entity().id()) + "/" + e.dimmed();
    }

    @ParameterizedTest(name = "read-enabled={0}, dim={1}")
    @CsvSource({
            "true,", "true, entity:account:a1", "true, entity:account:a2", "true, entity:order:o2", "true, entity:account:a-meta",
            "false,", "false, entity:account:a2", "false, entity:account:a-meta",
    })
    void liveAndHistory_attributeAndDimAlike(boolean readEnabled, String dim) {
        // the registry keeps v1's first use, so v2 looks newest
        StampRegistry registry = new StampRegistry(() -> new StampRegistry.Snapshot(
                Map.of(V1.stamp(), TopicIndexPlan.parseCanonical(V1.canonicalConfig()),
                       V2.stamp(), TopicIndexPlan.parseCanonical(V2.canonicalConfig())),
                Map.of("feed", List.of(V2.stamp(), V1.stamp())), Map.of(), Set.of("general_feed")));
        IndexReadResolver resolver = new IndexReadResolver(registry, () -> readEnabled, t -> Set.of("account", "order"));
        EntityAttributor attributor = new EntityAttributor(v1Router());
        String[] dims = dim == null ? null : new String[]{dim};
        StreamSql sql = new StreamSql();
        StreamService history = new StreamService(new StreamCatalog(executor, sql), executor, sql, attributor, executor, resolver);
        FollowAttribution session = new FollowAttribution(resolver, ResolvedSource.ofTopics(List.of("feed"), Map.of()));
        StreamQuery follow = StreamQuery.forFollow("feed", null, null, "partition", null, null, dims);

        List<StreamEvent> read = history.events(StreamQuery.of("feed", null, null, "partition", null, null, null, dims, T0,
                T0.plusSeconds(60)), 10, null, null).events();
        List<String> liveEvents = read.stream()
                .map(e -> describe(StreamFollowService.toEvent(live.get(e.offset()), follow, attributor, session.current())))
                .toList();

        assertThat(read).extracting(StreamEvent::offset).containsExactly(1L, 2L, 3L, 4L, 5L);
        assertThat(liveEvents).isEqualTo(read.stream().map(StreamFollowParityTest::describe).toList());
        assertThat(read.get(1).entity()).isEqualTo(new StreamEntityRef("account", "a2"));   // v2: the router decides
        assertThat(read.get(4).entity()).isEqualTo(new StreamEntityRef("account", readEnabled ? "a-meta" : "a5"));
    }
}
