package com.joxette.replay;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.ParsedValue;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Parity: the router (now evaluating through {@code MessageIndexer} on one shared parse) routes every message exactly
 * as the pre-A10 router did — general route and label, entity routes with the winning matcher's label, buckets — under
 * every topic mode and mapping mode, with the index off and on, and counts the same extraction failures. Every matcher
 * here is labelled: an unlabelled matcher (new with A3) takes the general label, covered in MessageRouterIndexTest.
 */
class MessageRouterParityTest {

    /**
     * The pre-A10 {@code MessageRouter.route}, verbatim in behaviour, over the same config. It evaluates matchers with
     * today's {@link EntityIdExtractor}, so header ids follow its current decoding: since the header-decoding fix a
     * value that is not UTF-8 yields its base64 text (as header fields and the timeline show it), not the replacement
     * characters the pre-A10 router produced. Every header in this corpus is valid UTF-8, where nothing changed;
     * {@code EntityIdExtractorTest.header_idIsTheStoredHeaderText} covers the rest.
     */
    static final class LegacyRouter {
        private final MessageRouterTest.StubConfigRepository repo;
        private final EntityIdExtractor extractor = new EntityIdExtractor();
        private final JoxetteMetrics metrics;

        LegacyRouter(MessageRouterTest.StubConfigRepository repo, JoxetteMetrics metrics) {
            this.repo = repo;
            this.metrics = metrics;
        }

        RouteDecision route(KafkaMessage message) {
            TopicMode topicMode = repo.listTopics().stream().filter(t -> t.topic().equals(message.topic()))
                    .map(t -> t.mode()).findFirst().orElse(TopicMode.GENERAL);
            boolean routeToGeneral = topicMode.writesGeneral();
            List<EntityRoute> entityRoutes = new ArrayList<>();
            if (topicMode.writesEntities()) {
                for (EntityTypeConfig etc : repo.listEntityTypes()) {
                    for (EntitySourceConfig src : repo.listSources(etc.entityType())) {
                        if (!src.topic().equals(message.topic())) continue;
                        matchEntry(etc, src, message).ifPresent(entityRoutes::add);
                        if (src.mode() == TopicMode.BOTH) routeToGeneral = true;
                    }
                }
            }
            GeneralRoute generalRoute = null;
            if (routeToGeneral) {
                String messageType = null;
                for (TopicMatcherConfig m : repo.listAllTopicMatchers()) {
                    if (!m.topic().equals(message.topic())) continue;
                    if (extractor.extract(message, m.idSource(), m.idExpression()).isPresent()) {
                        messageType = m.messageType();
                        break;
                    }
                }
                generalRoute = new GeneralRoute(messageType);
            }
            return new RouteDecision(message, generalRoute, List.copyOf(entityRoutes));
        }

        private Optional<EntityRoute> matchEntry(EntityTypeConfig etc, EntitySourceConfig src, KafkaMessage message) {
            for (MatcherConfig matcher : src.matchers()) {
                EntityIdExtractor.Extraction ex =
                        extractor.extractDetailed(message, matcher.idSource(), matcher.idExpression(), true);
                if (ex.failed()) {
                    metrics.entityExtractionFailures(message.topic(), etc.entityType()).increment();
                    continue;
                }
                if (ex.value().isPresent()) {
                    String id = ex.value().get();
                    return Optional.of(new EntityRoute(etc.entityType(), id,
                            MessageRouter.computeBucket(etc.entityType(), id, etc.buckets()), matcher.messageType(),
                            message.topic()));
                }
            }
            return Optional.empty();
        }
    }

    static MessageRouterTest.StubConfigRepository config(TopicMode topicMode, TopicMode mappingMode) {
        MessageRouterTest.StubConfigRepository repo = new MessageRouterTest.StubConfigRepository();
        repo.addTopic("feed", topicMode);
        // alphabetical, as listEntityTypes returns them (ORDER BY entity_type)
        repo.addEntityType("fixture", 64);
        repo.addEntityType("market", 7);
        repo.addEntityType("session", 256);
        repo.addSource("fixture", "feed", mappingMode, List.of(
                new MatcherConfig(1, 0, "FixtureFlat", IdSource.VALUE, "$.fixtureId"),
                new MatcherConfig(2, 1, "FixtureNested", IdSource.VALUE, "$.fixture.id"),
                new MatcherConfig(3, 2, "FixtureHeader", IdSource.HEADER, "fixture-id")));
        repo.addSource("market", "feed", mappingMode, List.of(
                new MatcherConfig(4, 0, "MarketScore", IdSource.VALUE, "$.score"),
                new MatcherConfig(5, 1, "MarketDeep", IdSource.VALUE, "$..marketId"),
                new MatcherConfig(6, 2, "MarketKey", IdSource.KEY, null)));
        repo.addSource("session", "feed", TopicMode.ENTITY_ONLY, List.of(
                new MatcherConfig(7, 0, "SessionHeader", IdSource.HEADER, "session")));
        repo.addTopicMatcher("feed", "Typed", IdSource.VALUE, "$.type");
        repo.addTopicMatcher("feed", "Fixture", IdSource.VALUE, "$.fixtureId");
        repo.addTopicMatcher("feed", "Keyed", IdSource.KEY, null);
        return repo;
    }

    static final String[][] MESSAGES = {
            // value, key, fixture-id header, session header
            {"{\"fixtureId\":\"1\",\"score\":3}", "k-1", "h-1", null},
            {"{\"fixtureId\":1,\"score\":3.25,\"type\":\"T\"}", null, null, "s-1"},
            {"{\"fixtureId\":true,\"score\":12345678901234}", null, null, null},
            {"{\"fixtureId\":null,\"fixture\":{\"id\":\"2\"}}", "k-1", "h-1", null},
            {"{\"fixtureId\":\"a\",\"fixture\":{\"id\":\"b\"},\"x\":{\"marketId\":\"m9\"}}", "k-2", "h-2", "s-2"},
            {"{\"fixtureId\":{\"a\":1},\"score\":[1,2]}", "k-1", null, null},
            {"{\"fixtureId\":\"a\",\"fixtureId\":\"b\"}", "k-1", "h-1", null},
            {"{\"fixtureId\":", "k-1", "h-1", null},
            {"null", null, "h-1", null},
            {"hello", null, null, null},
            {"[1,2]", "k-1", null, null},
            {"{\"score\":99999999999999999999999}", "k-1", null, null},
            {"{\"fixtureId\":\"\\ud800\"}", null, "h-1", null},
            {null, "k-only", null, null},
            {"", null, null, "s-3"},
            // a header with a null value: today an NPE that failed the batch, now a failed extraction (counted)
            {"{\"score\":5}", null, "\u0000NULL", "\u0000NULL"},
            // a later matcher that fails after a winner (null header after fixtureId wins): not logged, not counted
            {"{\"fixtureId\":\"1\",\"score\":5}", null, "\u0000NULL", null},
    };

    static KafkaMessage message(String[] row) {
        List<KafkaMessage.Header> headers = new ArrayList<>();
        if (row[2] != null) headers.add(header("fixture-id", row[2]));
        if (row[3] != null) headers.add(header("session", row[3]));
        return new KafkaMessage("feed", 3, 64, 1_000, row[1],
                row[0] == null ? null : row[0].getBytes(StandardCharsets.UTF_8), headers);
    }

    static KafkaMessage.Header header(String key, String value) {
        return new KafkaMessage.Header(key, "\u0000NULL".equals(value) ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    static Stream<Arguments> cases() {
        List<Arguments> out = new ArrayList<>();
        for (TopicMode topicMode : TopicMode.values()) {
            for (TopicMode mappingMode : List.of(TopicMode.BOTH, TopicMode.ENTITY_ONLY)) {
                for (boolean indexOn : List.of(false, true)) {
                    for (int i = 0; i < MESSAGES.length; i++) {
                        out.add(Arguments.of(topicMode, mappingMode, indexOn, i));
                    }
                }
            }
        }
        return out.stream();
    }

    static final List<IndexedFieldConfig> FIELDS = List.of(
            new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING),
            new IndexedFieldConfig("fixtureRef", IdSource.VALUE, "$.fixture.id", IndexedFieldType.STRING),
            new IndexedFieldConfig("score", IdSource.VALUE, "$.score", IndexedFieldType.DOUBLE),
            new IndexedFieldConfig("sess", IdSource.HEADER, "session", IndexedFieldType.STRING),
            new IndexedFieldConfig("k", IdSource.KEY, null, IndexedFieldType.STRING));

    @ParameterizedTest(name = "topic={0} mapping={1} index={2} message #{3}")
    @MethodSource("cases")
    void routesExactlyAsBefore_andParsesTheValueAtMostOnce(TopicMode topicMode, TopicMode mappingMode, boolean indexOn,
                                                         int row) {
        MessageRouterTest.StubConfigRepository repo = config(topicMode, mappingMode);
        SimpleMeterRegistry legacyRegistry = new SimpleMeterRegistry();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        JoxetteProperties props = new JoxetteProperties();
        props.getIndex().setEnabled(indexOn);
        MessageRouterIndexTest.StubIndexRepo index = new MessageRouterIndexTest.StubIndexRepo();
        index.fields.put("feed", FIELDS);
        MessageRouter router = new MessageRouter(repo, new EntityIdExtractor(), new JoxetteMetrics(registry), index, props);
        KafkaMessage m = message(MESSAGES[row]);

        RouteDecision expected = new LegacyRouter(repo, new JoxetteMetrics(legacyRegistry)).route(m);
        ParsedValue parsed = new ParsedValue(m.value());
        RouteDecision actual = router.snapshot().route(m, parsed);

        assertThat(actual.generalRoute()).isEqualTo(expected.generalRoute());
        assertThat(actual.entityRoutes()).isEqualTo(expected.entityRoutes());
        assertThat(router.resolveEntityRoutes(m)).isEqualTo(expected.entityRoutes());
        for (String type : List.of("fixture", "market", "session")) {
            assertThat(failures(registry, type)).as("extraction failures for %s", type).isEqualTo(failures(legacyRegistry, type));
        }
        assertThat(parsed.parseCount()).isLessThanOrEqualTo(1);
        assertThat(actual.metadata() != null).isEqualTo(indexOn);
        if (indexOn) {
            actual.entityRoutes().forEach(r -> assertThat(actual.metadata().entities()).containsEntry(r.entityType(), r.entityId()));
            assertThat(actual.metadata().entities()).hasSize(actual.entityRoutes().size());
        }
    }

    static double failures(SimpleMeterRegistry registry, String type) {
        Counter c = registry.find("joxette.recording.entity_extraction_failures").tag("entity_type", type).counter();
        return c == null ? 0.0 : c.count();
    }
}
