package com.joxette.index;

import com.joxette.config.JoxetteProperties.Index.ConflictCheck;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.MessageRouter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.joxette.replay.KafkaMessage;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.AbstractList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class MessageIndexerTest {

    static final MatcherConfig A = new MatcherConfig(1, null, null, IdSource.VALUE, "$.fixtureId");
    static final MatcherConfig B = new MatcherConfig(2, null, null, IdSource.VALUE, "$.fixture.id");
    static final MatcherConfig H = new MatcherConfig(3, null, null, IdSource.HEADER, "fixture-id");
    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig SPORT = new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG);
    static final IndexedFieldConfig TYPE = new IndexedFieldConfig("typeId", IdSource.HEADER, "x-type", IndexedFieldType.STRING);

    final MessageIndexer indexer = new MessageIndexer(new EntityIdExtractor());

    static TopicIndexPlan plan(List<MatcherConfig> matchers, List<IndexedFieldConfig> fields) {
        return TopicIndexPlan.build("feed", List.of(new TopicIndexPlan.EntityRule("fixture", matchers)), fields);
    }

    static KafkaMessage msg(long offset, String json, String header) {
        List<KafkaMessage.Header> headers = header == null ? List.of()
                : List.of(new KafkaMessage.Header("fixture-id", header.getBytes(StandardCharsets.UTF_8)),
                          new KafkaMessage.Header("x-type", "T".getBytes(StandardCharsets.UTF_8)));
        return new KafkaMessage("feed", 0, offset, 0, null, json.getBytes(StandardCharsets.UTF_8), headers);
    }

    MessageIndexer.Evaluation run(TopicIndexPlan plan, KafkaMessage m, ParsedValue parsed, ConflictCheck check, boolean metadata) {
        return indexer.evaluate(m, parsed, plan, check, 64, metadata, null);
    }

    @ParameterizedTest(name = "{0} -> matcher {1} id {2}")
    @CsvSource(delimiter = '|', value = {
            "{\"fixtureId\":\"1\"}                        | 0 | 1",
            "{\"fixture\":{\"id\":\"2\"}}                 | 1 | 2",
            "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"1\"}} | 0 | 1"})
    void firstPresentIdWins_andTheSameIdLaterIsNoConflict(String json, int ordinal, String id) {
        KafkaMessage m = msg(0, json, null);
        MessageIndexer.Evaluation ev = run(plan(List.of(A, B), List.of()), m, new ParsedValue(m.value()), ConflictCheck.ALL, false);

        assertThat(ev.winners().get("fixture").ordinal()).isEqualTo(ordinal);
        assertThat(ev.winners().get("fixture").id()).isEqualTo(id);
        assertThat(ev.conflicts()).isEmpty();
    }

    @Test
    void reorderingChangesTheWinner() {
        KafkaMessage m = msg(0, "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"2\"}}", null);
        assertThat(run(plan(List.of(B, A), List.of()), m, new ParsedValue(m.value()), ConflictCheck.OFF, false)
                .winners().get("fixture").id()).isEqualTo("2");
    }

    @Test
    void aThrowingMatcherIsSkipped_andReportedWhileNoWinnerExists() {
        KafkaMessage m = msg(0, "{\"fixtureId\":", "h-1");
        List<String> failed = new ArrayList<>();

        MessageIndexer.Evaluation ev = indexer.evaluate(m, new ParsedValue(m.value()), plan(List.of(A, H), List.of()),
                ConflictCheck.ALL, 64, false, (type, matcher, reason) -> failed.add(type + ":" + matcher.idExpression()));

        assertThat(ev.winners().get("fixture").id()).isEqualTo("h-1");
        assertThat(failed).containsExactly("fixture:$.fixtureId");
    }

    @ParameterizedTest(name = "{0} at offset {1}: {2} conflict(s)")
    @CsvSource({"ALL, 1, 1", "SAMPLED, 128, 1", "SAMPLED, 127, 0", "OFF, 128, 0"})
    void conflictCheckModes(ConflictCheck check, long offset, int conflicts) {
        KafkaMessage m = msg(offset, "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"2\"}}", null);
        MessageIndexer.Evaluation ev = run(plan(List.of(A, B), List.of()), m, new ParsedValue(m.value()), check, false);

        assertThat(ev.conflicts()).hasSize(conflicts);
        if (conflicts == 1) {
            assertThat(ev.conflicts().getFirst())
                    .isEqualTo(new MessageIndexer.Conflict("fixture", 0, "1", 1, "2"));
        }
    }

    static final MatcherConfig DEEP_SCAN = new MatcherConfig(8, null, null, IdSource.VALUE, "$..id");

    /**
     * {@code all}: a later deep-scan matcher (a legacy re-parse and walk) runs only on the sampled cadence
     * (offset % 64 == 0); later key/header/simple-path matchers run on every message. {@code sampled}: all on cadence.
     */
    @ParameterizedTest(name = "{0} at offset {1}: deep scan evaluated={2}, simple later matchers evaluated={3}")
    @CsvSource({"ALL, 7, false, true", "ALL, 128, true, true", "SAMPLED, 7, false, false", "SAMPLED, 128, true, true",
            "OFF, 128, false, false"})
    void anExpensiveLaterMatcher_runsOnlyOnTheSampledCadence(ConflictCheck check, long offset, boolean deepEvaluated,
                                                            boolean simpleEvaluated) {
        EntityIdExtractor extractor = new EntityIdExtractor();
        MessageIndexer cadenced = new MessageIndexer(extractor);
        KafkaMessage m = msg(offset, "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"2\"}}", "h-3");
        TopicIndexPlan p = TopicIndexPlan.build("feed", List.of(
                new TopicIndexPlan.EntityRule("fixture", List.of(A, DEEP_SCAN)),
                new TopicIndexPlan.EntityRule("market", List.of(A, B, H))), List.of());

        MessageIndexer.Evaluation ev = cadenced.evaluate(m, new ParsedValue(m.value()), p, check, 64, false, null);

        assertThat(extractor.legacyParseCount()).isEqualTo(deepEvaluated ? 1 : 0);
        assertThat(ev.conflicts().stream().filter(c -> c.entityType().equals("fixture")).count())
                .isEqualTo(deepEvaluated ? 1 : 0);   // $..id yields ["2"], not "1"
        assertThat(ev.conflicts().stream().filter(c -> c.entityType().equals("market")).map(MessageIndexer.Conflict::ordinal))
                .containsExactlyElementsOf(simpleEvaluated ? List.of(1, 2) : List.of());
        assertThat(ev.winners().get("fixture").id()).isEqualTo("1");
    }

    @Test
    void aDeepScanDecidingMatcher_alwaysRuns() {
        EntityIdExtractor extractor = new EntityIdExtractor();
        KafkaMessage m = msg(7, "{\"x\":{\"id\":\"5\"}}", null);

        MessageIndexer.Evaluation ev = new MessageIndexer(extractor).evaluate(m, new ParsedValue(m.value()),
                plan(List.of(A, DEEP_SCAN), List.of()), ConflictCheck.ALL, 64, false, null);

        assertThat(ev.winners().get("fixture").id()).isEqualTo("[\"5\"]");
        assertThat(extractor.legacyParseCount()).isEqualTo(1);
    }

    @ParameterizedTest(name = "{0}: {1} parse(s)")
    @CsvSource({"OFF, 0", "ALL, 1"})
    void laterMatchersOnlyRunWhenChecked(ConflictCheck check, int parses) {
        KafkaMessage m = msg(0, "{\"fixtureId\":\"9\"}", "h-1");
        ParsedValue parsed = new ParsedValue(m.value());

        run(plan(List.of(H, A), List.of()), m, parsed, check, false);

        assertThat(parsed.parseCount()).isEqualTo(parses);
    }

    @Test
    void valueRulesAndFieldsShareOneParse_headerOnlyRulesNeverParse() {
        KafkaMessage m = msg(0, "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"1\"},\"status\":\"LIVE\",\"sportId\":10}", "h-1");
        ParsedValue shared = new ParsedValue(m.value());
        run(plan(List.of(A, B), List.of(STATUS, SPORT)), m, shared, ConflictCheck.ALL, true);
        assertThat(shared.parseCount()).isEqualTo(1);

        ParsedValue untouched = new ParsedValue(m.value());
        run(plan(List.of(H), List.of(TYPE)), m, untouched, ConflictCheck.ALL, true);
        assertThat(untouched.parseCount()).isZero();
    }

    @Test
    void metadata_isBuiltOnlyWhenAsked_andCarriesWinnersFieldsAndSkipped() {
        KafkaMessage m = msg(0, "{\"fixtureId\":\"1\",\"status\":{\"x\":1},\"sportId\":10}", null);
        TopicIndexPlan p = plan(List.of(A), List.of(STATUS, SPORT));

        assertThat(run(p, m, new ParsedValue(m.value()), ConflictCheck.ALL, false).metadata()).isNull();
        IndexedMetadata md = run(p, m, new ParsedValue(m.value()), ConflictCheck.ALL, true).metadata();

        assertThat(md.entities()).containsEntry("fixture", "1");
        assertThat(md.matched()).containsEntry("fixture", 1L);
        assertThat(md.fields()).containsEntry("sportId", 10L).doesNotContainKey("status");
        assertThat(md.skipped()).containsExactly("status");
        assertThat(md.stamp()).isEqualTo(p.stamp());
    }

    @ParameterizedTest(name = "{0}: matched {1}")
    @CsvSource(delimiter = '|', value = {
            "{\"fixtureId\":\"1\"}                          | 1",
            "{\"fixture\":{\"id\":\"2\"}}                   | 2",
            "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"2\"}} | 2"})
    void matched_isTheWinnersId_notItsOrdinal_andAConflictDoesNotChangeIt(String json, long matcherId) {
        KafkaMessage m = msg(0, json, null);
        // B (id 2) first: ordinal 0 holds id 2, ordinal 1 holds id 1
        IndexedMetadata md = run(plan(List.of(B, A), List.of()), m, new ParsedValue(m.value()), ConflictCheck.ALL, true).metadata();

        assertThat(md.matched()).containsExactly(java.util.Map.entry("fixture", matcherId));
    }

    @Test
    void noWinner_orAnIdLessWinner_recordsNoMatcher() {
        KafkaMessage none = msg(0, "{\"other\":1}", null);
        assertThat(run(plan(List.of(A), List.of()), none, new ParsedValue(none.value()), ConflictCheck.ALL, true)
                .metadata().matched()).isEmpty();

        KafkaMessage hit = msg(0, "{\"fixtureId\":\"1\"}", null);
        MatcherConfig unsaved = new MatcherConfig(null, IdSource.VALUE, "$.fixtureId");
        IndexedMetadata md = run(plan(List.of(unsaved), List.of()), hit, new ParsedValue(hit.value()), ConflictCheck.ALL, true).metadata();
        assertThat(md.entities()).containsEntry("fixture", "1");
        assertThat(md.matched()).isEmpty();
    }

    // ---- A7 parity: the ids MessageIndexer routes equal MessageRouter's for the same message ----

    static final MatcherConfig DEEP = new MatcherConfig(4, null, null, IdSource.VALUE, "$..id");
    static final MatcherConfig KEY = new MatcherConfig(5, null, null, IdSource.KEY, null);
    static final MatcherConfig SCORE = new MatcherConfig(6, null, null, IdSource.VALUE, "$.score");

    /** Matchers without ordinals: the plan keeps list order, the order the router tries them in. */
    static final Map<String, List<MatcherConfig>> PARITY_RULES = Map.of(
            "fixture", List.of(withoutOrdinal(A), withoutOrdinal(B), withoutOrdinal(H)),
            "market", List.of(withoutOrdinal(SCORE), withoutOrdinal(DEEP), withoutOrdinal(KEY)));

    static MatcherConfig withoutOrdinal(MatcherConfig m) {
        return new MatcherConfig(m.id(), null, null, m.idSource(), m.idExpression());
    }

    static MessageRouter routerFor(Map<String, List<MatcherConfig>> rules) {
        ConfigRepository repo = new ConfigRepository(null, null) {
            @Override public List<TopicConfig> listTopics() {
                return List.of(new TopicConfig("feed", TopicMode.BOTH, false, false, null, "latest", null));
            }
            @Override public List<EntityTypeConfig> listEntityTypes() {
                return rules.keySet().stream().map(t -> new EntityTypeConfig(t, 16, null)).toList();
            }
            @Override public List<EntitySourceConfig> listSources(String type) {
                return List.of(new EntitySourceConfig(type, "feed", TopicMode.BOTH, rules.get(type)));
            }
            @Override public List<TopicMatcherConfig> listAllTopicMatchers() { return List.of(); }
        };
        return new MessageRouter(repo, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()));
    }

    @ParameterizedTest(name = "[{index}] value={0} key={1} header={2}")
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "{\"fixtureId\":\"1\",\"score\":3}            | k-1  | h-1",
            "{\"fixtureId\":1,\"score\":3.25}             | NULL | NULL",
            "{\"fixtureId\":true,\"score\":12345678901234} | NULL | NULL",
            "{\"fixtureId\":null,\"fixture\":{\"id\":\"2\"}} | k-1 | h-1",
            "{\"fixtureId\":{\"a\":1},\"score\":[1,2]}    | k-1  | NULL",
            "{\"fixtureId\":\"a\",\"fixtureId\":\"b\"}     | k-1  | h-1",
            "{\"fixtureId\":                              | k-1  | h-1",
            "null                                         | NULL | h-1",
            "hello                                        | NULL | NULL",
            "[1,2]                                        | k-1  | NULL",
            "{\"fixture\":{\"id\":7},\"x\":{\"id\":\"8\"}} | NULL | NULL",
            "{\"score\":99999999999999999999999}          | k-1  | NULL",
            "{\"fixtureId\":\"\\ud800\"}                   | NULL | h-1"})
    void routedIds_equalMessageRoutersIds(String json, String key, String header) {
        List<KafkaMessage.Header> headers = header == null ? List.of()
                : List.of(new KafkaMessage.Header("fixture-id", header.getBytes(StandardCharsets.UTF_8)));
        KafkaMessage m = new KafkaMessage("feed", 0, 7, 0, key, json.getBytes(StandardCharsets.UTF_8), headers);
        TopicIndexPlan p = TopicIndexPlan.build("feed", PARITY_RULES.entrySet().stream()
                .map(e -> new TopicIndexPlan.EntityRule(e.getKey(), e.getValue())).toList(), List.of());

        Map<String, String> routed = routerFor(PARITY_RULES).resolveEntityRoutes(m).stream()
                .collect(Collectors.toMap(EntityRoute::entityType, EntityRoute::entityId, (a, b) -> a, TreeMap::new));
        MessageIndexer.Evaluation ev = run(p, m, new ParsedValue(m.value()), ConflictCheck.ALL, true);
        Map<String, String> indexed = new TreeMap<>();
        ev.winners().forEach((type, w) -> indexed.put(type, w.id()));

        assertThat(indexed).isEqualTo(routed);
        assertThat(ev.metadata().entities()).isEqualTo(routed);
        assertThat(ev.metadata().matched().keySet()).isEqualTo(routed.keySet());
    }

    // ---- one bad message never fails a batch ----

    /** Headers that throw on any access: stands in for anything unexpected while reading a message. */
    static final List<KafkaMessage.Header> EXPLODING_HEADERS = new AbstractList<>() {
        @Override public KafkaMessage.Header get(int index) { throw new IllegalStateException("boom"); }
        @Override public int size() { throw new IllegalStateException("boom"); }
    };

    @Test
    void aMatcherThatThrowsUnexpectedly_isSkippedLikeAFailedExtraction() {
        KafkaMessage m = new KafkaMessage("feed", 0, 0, 0, null,
                "{\"fixtureId\":\"1\"}".getBytes(StandardCharsets.UTF_8), EXPLODING_HEADERS);
        List<String> failed = new ArrayList<>();

        MessageIndexer.Evaluation ev = indexer.evaluate(m, new ParsedValue(m.value()), plan(List.of(H, A), List.of()),
                ConflictCheck.ALL, 64, true, (type, matcher, reason) -> failed.add(type + ":" + matcher.idExpression()));

        assertThat(ev.winners().get("fixture").id()).isEqualTo("1");
        assertThat(failed).containsExactly("fixture:fixture-id");
        assertThat(ev.metadata().entities()).containsEntry("fixture", "1");
        assertThat(ev.metadata().matched()).containsEntry("fixture", 1L);
        assertThat(ev.indexFailed()).isFalse();
    }

    @Test
    void aMetadataBuildThatThrows_leavesTheMessageMetadataLess_routedAndFlagged() {
        KafkaMessage m = new KafkaMessage("feed", 0, 0, 0, null,
                "{\"fixtureId\":\"1\",\"status\":\"LIVE\"}".getBytes(StandardCharsets.UTF_8), EXPLODING_HEADERS);
        TopicIndexPlan p = plan(List.of(A), List.of(STATUS, TYPE));

        MessageIndexer.Evaluation ev = run(p, m, new ParsedValue(m.value()), ConflictCheck.ALL, true);

        assertThat(ev.winners().get("fixture").id()).isEqualTo("1");
        assertThat(ev.metadata()).isNull();
        assertThat(ev.indexFailed()).isTrue();

        MessageIndexer.Evaluation without = run(p, m, new ParsedValue(m.value()), ConflictCheck.ALL, false);
        assertThat(without.metadata()).isNull();
        assertThat(without.indexFailed()).isFalse();
    }

    @ParameterizedTest(name = "warnOnIndexFailure={0} -> {1} WARN(s)")
    @CsvSource({"true, 1", "false, 0"})
    void aFailedMetadataBuild_isLoggedUnlessTheIndexerIsQuiet(boolean warn, int expectedWarns) {
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(MessageIndexer.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            KafkaMessage m = new KafkaMessage("feed", 0, 0, 0, null,
                    "{\"fixtureId\":\"1\"}".getBytes(StandardCharsets.UTF_8), EXPLODING_HEADERS);
            MessageIndexer.Evaluation ev = new MessageIndexer(new EntityIdExtractor(), warn).evaluate(m, new ParsedValue(m.value()),
                    plan(List.of(A), List.of(TYPE)), ConflictCheck.ALL, 1, true, null);

            assertThat(ev.indexFailed()).isTrue();
            assertThat(appender.list).filteredOn(e -> e.getLevel() == Level.WARN).hasSize(expectedWarns);
        } finally {
            logger.detachAppender(appender);
        }
    }
}
