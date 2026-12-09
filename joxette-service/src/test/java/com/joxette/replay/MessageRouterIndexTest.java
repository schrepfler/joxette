package com.joxette.replay;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class MessageRouterIndexTest {

    /** Fields from memory; records registrations; can be told to fail them (a collision) for some topics. */
    static class StubIndexRepo extends IndexConfigRepository {
        final Map<String, List<IndexedFieldConfig>> fields = new HashMap<>();
        final List<String> registered = new ArrayList<>();
        final Set<String> collideOn = new HashSet<>();

        StubIndexRepo() { super(null, null); }

        @Override public Map<String, List<IndexedFieldConfig>> listAllFields() { return Map.copyOf(fields); }

        final List<String> marked = new ArrayList<>();

        @Override public void registerStamp(String stamp, String topic, String config) throws SQLException {
            if (collideOn.contains(topic)) throw new SQLException("metadata index stamp collision: " + stamp);
            registered.add(topic + "@" + stamp);
        }

        @Override public void markStampWritten(String stamp) {
            marked.add(stamp);
        }
    }

    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig TYPE_HEADER = new IndexedFieldConfig("typeId", IdSource.HEADER, "x-type", IndexedFieldType.STRING);

    MessageRouterTest.StubConfigRepository config;
    StubIndexRepo index;
    SimpleMeterRegistry registry;
    JoxetteProperties props;

    @BeforeEach
    void setUp() {
        config = new MessageRouterTest.StubConfigRepository();
        config.addTopic("feed", TopicMode.BOTH);
        config.addTopic("other", TopicMode.BOTH);
        config.addEntityType("fixture", 16);
        config.addEntityType("market", 16);
        config.addSource("fixture", "feed", TopicMode.BOTH, List.of(
                new MatcherConfig(31, 0, null, IdSource.VALUE, "$.fixtureId"),
                new MatcherConfig(32, 1, "nested", IdSource.VALUE, "$.fixture.id")));
        config.addSource("market", "feed", TopicMode.BOTH, List.of(new MatcherConfig(41, 0, "m", IdSource.VALUE, "$.marketId")));
        config.addSource("fixture", "other", TopicMode.BOTH, List.of(new MatcherConfig(51, 0, "o", IdSource.VALUE, "$.fixtureId")));
        config.addTopicMatcher("feed", "FixtureEvent", IdSource.VALUE, "$.fixtureId");
        index = new StubIndexRepo();
        index.fields.put("feed", List.of(STATUS));
        index.fields.put("other", List.of(STATUS));
        registry = new SimpleMeterRegistry();
        props = new JoxetteProperties();
    }

    MessageRouter router() {
        return new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(registry), index, props);
    }

    static KafkaMessage msg(String topic, String json) {
        return new KafkaMessage(topic, 0, 7, 0, null, json.getBytes(StandardCharsets.UTF_8), List.of());
    }

    static KafkaMessage msg(String json) {
        return msg("feed", json);
    }

    double count(String name, String... tags) {
        Counter c = registry.find(name).tags(tags).counter();
        return c == null ? 0.0 : c.count();
    }

    @Test
    void routes_keepTypeOrder_andAnUnlabelledMatcherTakesTheGeneralLabel() {
        RouteDecision d = router().route(msg("{\"fixtureId\":\"f1\",\"marketId\":\"m1\"}"));

        assertThat(d.entityRoutes()).extracting(EntityRoute::entityType).containsExactly("fixture", "market");
        assertThat(d.entityRoutes().getFirst().messageType()).isEqualTo("FixtureEvent");
        assertThat(d.entityRoutes().get(1).messageType()).isEqualTo("m");
        assertThat(d.generalRoute().messageType()).isEqualTo("FixtureEvent");
    }

    /**
     * Stamps are registered on every reload, but marked written (so the scrubs consider the topic) only while the index
     * is enabled: a reload with it off marks nothing; enabled later, the next reload marks the stamps already
     * registered, once per process.
     */
    @Test
    void stampsAreMarkedWrittenOnlyWhileTheIndexIsEnabled_alsoWhenEnabledLater() throws Exception {
        MessageRouter router = router();
        router.reload();
        assertThat(index.registered).isNotEmpty();
        assertThat(index.marked).as("index off").isEmpty();

        props.getIndex().setEnabled(true);
        router.reload();
        List<String> stamps = index.registered.stream().map(r -> r.substring(r.indexOf('@') + 1)).distinct().toList();
        assertThat(index.marked).containsExactlyInAnyOrderElementsOf(stamps);

        router.reload();
        assertThat(index.marked).as("once per process per stamp").hasSize(stamps.size());
    }

    /** The same on a real registry: {@link com.joxette.index.IndexedTopics} sees a topic only once the index wrote it. */
    @Test
    void aReloadWithTheIndexOff_leavesNoIndexedTopic_enablingItFillsThem() throws Exception {
        try (java.sql.Connection c = com.joxette.support.DuckDBTestSupport.newConnection()) {
            IndexConfigRepository real = new IndexConfigRepository(c, props);
            MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(registry), real,
                    props);
            router.reload();
            assertThat(real.listAllStamps()).isNotEmpty();
            assertThat(com.joxette.index.IndexedTopics.stampedTopics(c)).isEmpty();

            props.getIndex().setEnabled(true);
            router.reload();
            assertThat(com.joxette.index.IndexedTopics.stampedTopics(c)).containsExactlyInAnyOrder("feed", "other");
        }
    }

    @ParameterizedTest(name = "index enabled={0}")
    @ValueSource(booleans = {false, true})
    void metadata_onlyWhenTheIndexIsEnabled_conflictsAlways(boolean enabled) {
        props.getIndex().setEnabled(enabled);
        RouteDecision d = router().route(msg("{\"fixtureId\":\"f1\",\"fixture\":{\"id\":\"f2\"},\"status\":\"LIVE\"}"));

        assertThat(d.metadata() != null).isEqualTo(enabled);
        if (enabled) {
            assertThat(d.metadata().entities()).containsEntry("fixture", "f1").doesNotContainKey("market");
            assertThat(d.metadata().matched()).containsEntry("fixture", 31L).doesNotContainKey("market");
            assertThat(d.metadata().fields()).containsEntry("status", "LIVE");
        }
        assertThat(registry.get("joxette.entity.matcher.conflicts").tag("entity_type", "fixture").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    void aSnapshot_keepsItsConfigAcrossAReload_andReloadRegistersStamps() throws Exception {
        MessageRouter router = router();
        MessageRouter.RoutingSnapshot before = router.snapshot();
        String oldStamp = before.plan("feed").stamp();
        assertThat(index.registered).contains("feed@" + oldStamp);

        index.fields.put("feed", List.of());
        router.reload();

        assertThat(before.plan("feed").stamp()).isEqualTo(oldStamp);
        String newStamp = router.snapshot().plan("feed").stamp();
        assertThat(newStamp).isNotEqualTo(oldStamp);
        assertThat(index.registered).contains("feed@" + newStamp);
    }

    @Test
    void reloadListeners_runAfterEachReload_andAThrowingOneNeitherEscapesNorStopsTheOthers() throws Exception {
        MessageRouter router = router();
        int[] calls = {0};
        router.addReloadListener(() -> { throw new IllegalStateException("listener boom"); });
        router.addReloadListener(() -> calls[0]++);
        index.fields.put("feed", List.of());

        router.reload();   // does not throw

        assertThat(calls[0]).isEqualTo(1);
        assertThat(router.snapshot().plan("feed").fields()).isEmpty();
    }

    @Test
    void aStampConfirmedInThisProcess_isNotRegisteredAgain() throws Exception {
        MessageRouter router = router();
        List<String> afterFirst = List.copyOf(index.registered);
        assertThat(afterFirst).hasSize(2);

        router.reload();
        assertThat(index.registered).isEqualTo(afterFirst);   // identical config: no registry writes

        index.fields.put("feed", List.of());
        router.reload();
        assertThat(index.registered).hasSize(3);              // only the changed topic's new stamp

        index.fields.put("feed", List.of(STATUS));
        router.reload();
        assertThat(index.registered).hasSize(3);              // reverting returns to a confirmed stamp
    }

    @Test
    void aFailedRegistration_isRetriedOnTheNextReload() throws Exception {
        index.collideOn.add("feed");
        MessageRouter router = router();
        assertThat(router.snapshot().plan("feed").isEmpty()).isTrue();

        index.collideOn.clear();
        router.reload();

        assertThat(router.snapshot().plan("feed").fields()).containsExactly(STATUS);
        assertThat(index.registered).anyMatch(r -> r.startsWith("feed@"));
    }

    @Test
    void aStampCollision_leavesOnlyThatTopicUnindexed_andTheReloadProceeds() throws Exception {
        props.getIndex().setEnabled(true);
        MessageRouter router = router();
        index.fields.put("feed", List.of());
        index.fields.put("other", List.of());
        index.collideOn.add("feed");

        router.reload();   // never throws for a per-topic failure

        MessageRouter.RoutingSnapshot s = router.snapshot();
        assertThat(s.plan("feed").isEmpty()).isTrue();
        assertThat(s.plan("other").fields()).isEmpty();
        assertThat(s.plan("other").isEmpty()).isFalse();
        RouteDecision d = s.route(msg("{\"fixtureId\":\"f1\",\"marketId\":\"m1\"}"));
        assertThat(d.metadata()).isNull();
        assertThat(d.entityRoutes()).extracting(EntityRoute::entityId).containsExactly("f1", "m1");
        assertThat(s.route(msg("other", "{\"fixtureId\":\"f1\"}")).metadata()).isNotNull();
        assertThat(count("joxette.index.plan.failures", "topic", "feed", "reason", "stamp")).isEqualTo(1.0);
        assertThat(count("joxette.index.plan.failures", "topic", "other")).isZero();
    }

    @ParameterizedTest(name = "index enabled={0}")
    @ValueSource(booleans = {false, true})
    void aPlanThatCannotBeBuilt_routesThatTopicAsToday_withoutMetadata_andOtherTopicsKeepTheirPlans(boolean enabled) {
        props.getIndex().setEnabled(enabled);
        String longType = "t" + "x".repeat(64);   // SchemaManager allows it, the index does not (> 64 chars)
        config.addEntityType(longType, 16);
        config.addSource(longType, "feed", TopicMode.BOTH, List.of(new MatcherConfig(61, 0, "long", IdSource.VALUE, "$.fixtureId")));

        MessageRouter router = router();
        MessageRouter.RoutingSnapshot s = router.snapshot();
        RouteDecision d = s.route(msg("{\"fixtureId\":\"f1\",\"marketId\":\"m1\",\"status\":\"LIVE\"}"));

        assertThat(d.entityRoutes()).extracting(EntityRoute::entityType).containsExactly("fixture", "market", longType);
        assertThat(d.entityRoutes()).extracting(EntityRoute::messageType).containsExactly("FixtureEvent", "m", "long");
        assertThat(d.metadata()).isNull();
        assertThat(s.plan("feed").isEmpty()).isTrue();
        assertThat(index.registered).noneMatch(r -> r.startsWith("feed@"));
        assertThat(s.plan("other").isEmpty()).isFalse();
        assertThat(s.route(msg("other", "{\"fixtureId\":\"f1\"}")).metadata() != null).isEqualTo(enabled);
        assertThat(count("joxette.index.plan.failures", "topic", "feed", "reason", "invalid")).isEqualTo(1.0);
    }

    @Test
    void anExtractionFailure_isLoggedAndCountedOnceByTheRouter() {
        props.getIndex().setEnabled(true);
        RouteDecision d = router().route(msg("{\"fixtureId\":"));

        assertThat(d.entityRoutes()).isEmpty();
        // fixture: two deciding matchers threw; market: one
        assertThat(count("joxette.recording.entity_extraction_failures", "topic", "feed", "entity_type", "fixture")).isEqualTo(2.0);
        assertThat(count("joxette.recording.entity_extraction_failures", "topic", "feed", "entity_type", "market")).isEqualTo(1.0);
    }

    /** Headers that throw on any access: stands in for anything unexpected while building metadata. */
    static final List<KafkaMessage.Header> EXPLODING_HEADERS = new AbstractList<>() {
        @Override public KafkaMessage.Header get(int i) { throw new IllegalStateException("boom"); }
        @Override public int size() { throw new IllegalStateException("boom"); }
    };

    @Test
    void aMetadataBuildThatThrows_isCounted_andTheMessageStillRoutes() {
        props.getIndex().setEnabled(true);
        index.fields.put("feed", List.of(STATUS, TYPE_HEADER));
        KafkaMessage m = new KafkaMessage("feed", 0, 7, 0, null,
                "{\"fixtureId\":\"f1\"}".getBytes(StandardCharsets.UTF_8), EXPLODING_HEADERS);

        RouteDecision d = router().route(m);

        assertThat(d.metadata()).isNull();
        assertThat(d.entityRoutes()).extracting(EntityRoute::entityId).containsExactly("f1");
        assertThat(count("joxette.index.build.failures", "topic", "feed")).isEqualTo(1.0);
    }

    @Test
    void resolveEntityRoutes_isQuiet_andMatchesRoute() {
        MessageRouter router = router();
        KafkaMessage m = msg("{\"fixtureId\":\"f1\",\"fixture\":{\"id\":\"f2\"}}");

        assertThat(router.resolveEntityRoutes(m)).isEqualTo(router.route(m).entityRoutes());
        assertThat(registry.get("joxette.entity.matcher.conflicts").counter().count()).isEqualTo(1.0);   // route() only
    }

    @Test
    void anIndexedTopic_snapshotPlanCarriesTheStamp_unknownTopicsGetAnEmptyPlan() {
        MessageRouter.RoutingSnapshot s = router().snapshot();

        TopicIndexPlan feed = s.plan("feed");
        assertThat(feed.entityTypes()).containsExactly("fixture", "market");
        assertThat(feed.fields()).containsExactly(STATUS);
        assertThat(s.plan("nope").isEmpty()).isTrue();
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"fieldsOnlyPlan", "emptyPlan", "failedPlan", "unknownTopic"})
    void currentStamp_isThePlanStampOnlyForABuiltRegisteredNonEmptyPlan(String scenario) {
        String topic = "feed";
        switch (scenario) {
            case "fieldsOnlyPlan" -> {
                config = new MessageRouterTest.StubConfigRepository();
                config.addTopic("feed", TopicMode.GENERAL);
            }
            case "emptyPlan" -> {
                config = new MessageRouterTest.StubConfigRepository();
                config.addTopic("feed", TopicMode.GENERAL);
                index.fields.put("feed", List.of());
            }
            case "failedPlan" -> index.collideOn.add("feed");
            default -> topic = "nope";
        }
        MessageRouter router = router();

        String expected = switch (scenario) {
            case "fieldsOnlyPlan" -> TopicIndexPlan.build("feed", List.of(), List.of(STATUS)).stamp();
            default -> null;
        };
        assertThat(router.currentStamp(topic)).isEqualTo(expected);
        if (expected != null) assertThat(router.currentStamp(topic)).isEqualTo(router.snapshot().plan(topic).stamp());
    }
}
