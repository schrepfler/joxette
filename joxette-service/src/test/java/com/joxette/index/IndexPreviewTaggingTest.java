package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class IndexPreviewTaggingTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open. */
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;
    ConfigRepository config;
    MessageRouter router;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "general", false);
        config.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "stored", IdSource.KEY, null)), null);
        index.replaceFields("feed", List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    static IndexPreviewService.PreviewTaggingRule rule(String messageType, String labelFrom, String idSource, String idExpression) {
        return new IndexPreviewService.PreviewTaggingRule(null, messageType, labelFrom, idSource, idExpression);
    }

    static IndexPreviewService.PreviewRequest request(List<IndexPreviewService.PreviewTaggingRule> rules, String... values) {
        List<IndexPreviewService.PreviewMessage> messages = Arrays.stream(values)
                .map(v -> new IndexPreviewService.PreviewMessage("k", v, null)).toList();
        return new IndexPreviewService.PreviewRequest(null, null, messages, null, null, null, null, null, null, null, rules);
    }

    @Test
    void draftTaggingRulesLabelEachMessage_andCountWinsPerPosition() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(List.of(
                        rule(null, "firstKey", "value", null),
                        rule("fallback", "literal", "key", null)),
                "{\"marketSet\":{}}", "{\"resultSet\":{}}", "[1]"));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::messageType)
                .containsExactly("marketSet", "resultSet", "fallback");
        assertThat(r.typeHits()).containsExactly(new IndexPreviewService.TypeHits(0, 2), new IndexPreviewService.TypeHits(1, 1));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::messageTypeOrdinal).containsExactly(0, 0, 1);
    }

    @Test
    void aMessageNoRuleLabelsHasNoType_andCountsNowhere() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(List.of(
                rule(null, "value", "value", "$.type")), "{\"type\":\"ok\"}", "{\"type\":\"not ok\"}", "{}"));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::messageType).containsExactly("ok", null, null);
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::messageTypeOrdinal).containsExactly(0, null, null);
        assertThat(r.typeHits()).containsExactly(new IndexPreviewService.TypeHits(0, 1));
    }

    @Test
    void anEmptyDraftLabelsNothing() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(List.of(), "{}"));
        assertThat(r.messages().getFirst().messageType()).isNull();
        assertThat(r.typeHits()).isEmpty();
    }

    @Test
    void omittedRulesAreTheStoredOnes() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(null, "{}"));
        assertThat(r.messages().getFirst().messageType()).isEqualTo("stored");
        assertThat(r.messages().getFirst().messageTypeOrdinal()).isZero();
        assertThat(r.typeHits()).containsExactly(new IndexPreviewService.TypeHits(0, 1));
    }

    /** The preview and ingest share TaggingLabels: the stored rules label a message as the router does. */
    @Test
    void omittedRulesLabelLikeTheRouter() throws Exception {
        config.replaceTaggingRules("feed", List.of(
                new TopicMatcherConfig("feed", null, null, null, com.joxette.management.LabelFrom.VALUE, IdSource.VALUE, "$.kind"),
                new TopicMatcherConfig("feed", null, null, null, com.joxette.management.LabelFrom.FIRST_KEY, IdSource.VALUE, null)),
                null);
        router.reload();
        String[] values = {"{\"kind\":\"a\"}", "{\"x\":1,\"kind\":\"bad label\"}", "[]", "{\"kind\":7}", "{\"a\":1,\"a\":2}"};
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(null, values));
        for (int i = 0; i < values.length; i++) {
            KafkaMessage m = new KafkaMessage("feed", 0, i, 0, "k", values[i].getBytes(StandardCharsets.UTF_8), List.of());
            String routed = router.route(m).generalRoute().messageType();
            assertThat(r.messages().get(i).messageType()).as(values[i]).isEqualTo(routed);
        }
    }

    @Test
    void skippedFieldsSayWhy() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(null, "{\"status\":{\"o\":1}}", "{\"status\":\"LIVE\"}"));
        assertThat(r.messages().get(0).fieldIssues()).containsExactly(java.util.Map.entry("status", "non_scalar"));
        assertThat(r.messages().get(1).fieldIssues()).isEmpty();
    }

    static Stream<Arguments> invalidDrafts() {
        return Stream.of(
                Arguments.of(List.of(rule("a", "literal", "value", "$.a"), rule("b", "literal", "value", null)),
                        "messageTypes[1].idExpression"),
                Arguments.of(List.of(rule(null, "sometimes", "value", "$.a")), "messageTypes[0].labelFrom"),
                Arguments.of(List.of(rule("a", "literal", null, "$.a")), "messageTypes[0].idSource"),
                Arguments.of(List.of(rule("a", "literal", "body", "$.a")), "messageTypes[0].idSource"),
                Arguments.of(List.of(rule(null, "literal", "value", "$.a")), "messageTypes[0].messageType"),
                Arguments.of(List.of(rule(null, "firstKey", "value", "$.a")), "messageTypes[0].idExpression"),
                Arguments.of(List.of(rule(null, "firstKey", "value", null), rule(null, "firstKey", "value", null)),
                        "messageTypes[1]"),
                Arguments.of(List.of(rule("a", "literal", "key", null), rule("b", "literal", "key", null)), "messageTypes[1]"),
                Arguments.of(List.of(rule("a", "literal", "value", "$.a"), rule("b", "literal", "value", " $.a ")),
                        "messageTypes[1].idExpression"),
                Arguments.of(Collections.nCopies(ConfigRepository.MAX_TAGGING_RULES + 1, rule(null, "firstKey", "value", null)),
                        "messageTypes"),
                Arguments.of(List.of(new IndexPreviewService.PreviewTaggingRule(999, "a", "literal", "key", null)),
                        "messageTypes[0].id"));
    }

    @ParameterizedTest
    @MethodSource("invalidDrafts")
    void invalidRulesNameTheirPosition(List<IndexPreviewService.PreviewTaggingRule> rules, String field) {
        assertThatThrownBy(() -> service.preview("feed", request(rules, "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo(field));
    }

    @Test
    void aNullEntryIs400() {
        List<IndexPreviewService.PreviewTaggingRule> rules = new ArrayList<>();
        rules.add(null);
        assertThatThrownBy(() -> service.preview("feed", request(rules, "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo("messageTypes"));
    }

    @Test
    void storedIdsAreAccepted_eachOnce() throws Exception {
        int id = config.listTopicMatchers("feed").getFirst().id();
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(id, "renamed", "literal", "key", null)), "{}"));
        assertThat(r.messages().getFirst().messageType()).isEqualTo("renamed");
        assertThatThrownBy(() -> service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(id, "renamed", "literal", "key", null),
                new IndexPreviewService.PreviewTaggingRule(id, "again", "literal", "value", "$.a")), "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo("messageTypes[1].id"));
    }

    /** messageTypes is not part of the sample: a sampleId is re-evaluated under another draft. */
    @Test
    void aSampleIdIsReevaluatedUnderAnotherDraft() throws Exception {
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 1, T0, T0, "k1", "{\"a\":{}}".getBytes(StandardCharsets.UTF_8));
        IndexPreviewService.PreviewResponse first = service.preview("feed",
                new IndexPreviewService.PreviewRequest(null, null, null, null, null, 500, "newest", null, null, null,
                        List.of(rule(null, "firstKey", "value", null))));
        assertThat(first.messages().getFirst().messageType()).isEqualTo("a");

        IndexPreviewService.PreviewResponse again = service.preview("feed",
                new IndexPreviewService.PreviewRequest(null, null, null, null, null, null, null, first.sampleId(), null, null,
                        List.of(rule("lit", "literal", "key", null))));

        assertThat(again.sampleId()).isEqualTo(first.sampleId());
        assertThat(again.messages().getFirst().messageType()).isEqualTo("lit");
        assertThat(service.cachedSamples()).isEqualTo(1);
    }

    @Test
    void aCancelledEvaluationStopsBeforeTagging() {
        TopicIndexPlan plan = TopicIndexPlan.build("feed", List.of(), List.of());
        List<PreviewSampler.SampledMessage> messages = IntStream.range(0, 3)
                .mapToObj(i -> new PreviewSampler.SampledMessage(new KafkaMessage("feed", 0, i, 0, "k", "{}".getBytes(StandardCharsets.UTF_8),
                        List.of()), null, null, false)).toList();
        CancelToken token = new CancelToken();
        token.cancel();
        assertThatThrownBy(() -> service.evaluate(plan, messages, List.of(new TopicMatcherConfig("feed", "t", IdSource.KEY, null)),
                token, null)).isInstanceOf(com.joxette.api.error.ConflictException.class);
    }

    static IndexPreviewService.PreviewRequest suggestingTypes(List<IndexPreviewService.PreviewTaggingRule> rules, String... values) {
        IndexPreviewService.PreviewRequest r = request(rules, values);
        return new IndexPreviewService.PreviewRequest(r.fields(), r.entities(), r.messages(), null, null, null, null, null, null,
                new IndexPreviewService.SuggestRequest(null, "messageType"), rules);
    }

    static String[] discriminated(int n) {
        return IntStream.range(0, n).mapToObj(i -> "{\"sport\":{\"x\":1},\"kind\":\"k" + (i % 3) + "\",\"other\":\"o" + (i % 2) + "\"}")
                .toArray(String[]::new);
    }

    /** Spec 6.2: {@code suggest: {kind: "messageType"}} lists discriminators; rules of the draft are not suggested again. */
    @Test
    void suggestMessageType_listsDiscriminators_withoutTheDraftsRules() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", suggestingTypes(List.of(), discriminated(30)));
        assertThat(r.suggestionsTruncated()).isFalse();
        assertThat(r.suggestionsCapped()).isFalse();
        assertThat(r.suggestions()).extracting(IndexPreviewService.Suggestion::source, IndexPreviewService.Suggestion::expression,
                        IndexPreviewService.Suggestion::labelFrom, IndexPreviewService.Suggestion::group)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("value", "$.other", "value", "(all)"),
                        org.assertj.core.groups.Tuple.tuple("value", "$.kind", "value", "(all)"));
        assertThat(r.suggestions()).allSatisfy(s -> {
            assertThat(s.entropy()).isNotNull();
            assertThat(s.purity()).isNull();
        });

        // the draft's value rules are not suggested again, whatever their spelling; a literal rule excludes nothing
        assertThat(service.preview("feed", suggestingTypes(List.of(rule(null, "value", "value", " $['kind'] "),
                rule("lit", "literal", "value", "$.other")), discriminated(30))).suggestions())
                .extracting(IndexPreviewService.Suggestion::expression).containsExactly("$.other");
        assertThat(service.preview("feed", suggestingTypes(List.of(rule(null, "value", "value", "$[\"other\"]")),
                discriminated(30))).suggestions())
                .extracting(IndexPreviewService.Suggestion::expression).containsExactly("$.kind");
    }

    @Test
    void suggestMessageType_usesTheStoredTypesForPurity() throws Exception {
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        for (int i = 0; i < 20; i++) {
            DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, i, T0.plusSeconds(i), T0, "k",
                    ("{\"kind\":\"" + (i % 2 == 0 ? "a" : "b") + "\",\"noise\":\"n" + (i % 4 < 2 ? 0 : 1) + "\"}")
                            .getBytes(StandardCharsets.UTF_8), i % 2 == 0 ? "A" : "B");
        }
        IndexPreviewService.PreviewResponse r = service.preview("feed",
                new IndexPreviewService.PreviewRequest(null, null, null, null, null, 500, "newest", null, null,
                        new IndexPreviewService.SuggestRequest(null, "messageType"), null));
        assertThat(r.suggestions()).extracting(IndexPreviewService.Suggestion::expression).containsExactly("$.kind");
        assertThat(r.suggestions().getFirst().purity()).isEqualTo(1.0);
        assertThat(r.suggestions().getFirst().entropy()).isNull();
    }

    /** A firstKey rule in the draft excludes the firstKey suggestion. */
    @Test
    void suggestMessageType_skipsFirstKeyWhenTheDraftHasIt() throws Exception {
        String[] values = IntStream.range(0, 30).mapToObj(i -> "{\"k" + (i % 3) + "\":{}}").toArray(String[]::new);
        assertThat(service.preview("feed", suggestingTypes(List.of(), values)).suggestions())
                .extracting(IndexPreviewService.Suggestion::labelFrom).containsExactly("firstKey");
        assertThat(service.preview("feed", suggestingTypes(List.of(rule(null, "firstKey", "value", null)), values)).suggestions())
                .isEmpty();
    }

    @Test
    void idSuggestionsCarryNoDiscriminatorMembers() throws Exception {
        IndexPreviewService.PreviewRequest r = request(null, IntStream.range(0, 6).mapToObj(i -> "{\"ref\":\"r" + i + "\"}")
                .toArray(String[]::new));
        IndexPreviewService.PreviewResponse out = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                r.messages(), null, null, null, null, null, null, new IndexPreviewService.SuggestRequest("fixture", null), null));
        assertThat(out.suggestions()).isNotEmpty().allSatisfy(s -> {
            assertThat(s.labelFrom()).isNull();
            assertThat(s.purity()).isNull();
            assertThat(s.entropy()).isNull();
        });
    }

    static Stream<Arguments> invalidSuggests() {
        return Stream.of(
                Arguments.of(new IndexPreviewService.SuggestRequest(null, "fields"), "suggest.kind"),
                Arguments.of(new IndexPreviewService.SuggestRequest(null, ""), "suggest.kind"),
                Arguments.of(new IndexPreviewService.SuggestRequest("fixture", "messageType"), "suggest"));
    }

    @ParameterizedTest
    @MethodSource("invalidSuggests")
    void invalidSuggestsAre400s(IndexPreviewService.SuggestRequest suggest, String field) {
        IndexPreviewService.PreviewRequest r = request(null, "{}");
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, r.messages(), null, null,
                null, null, null, null, suggest, null)))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo(field));
    }

    @Test
    void suggestMessageType_isSkippedWhenLessThanASecondOfTheBudgetIsLeft() throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        var bounded = new IndexPreviewService(config, new IndexConfigRepository(conn, props), router, new EntityIdExtractor(),
                executor, props, new IndexPreviewServiceTest.TickingClock(), Duration.ofMillis(3500),
                IndexPreviewService.MAX_SAMPLE_BYTES);
        IndexPreviewService.PreviewResponse r = bounded.preview("feed", suggestingTypes(List.of(), discriminated(2)));
        assertThat(r.truncated()).isFalse();
        assertThat(r.suggestionsTruncated()).isTrue();
        assertThat(r.suggestions()).isEmpty();
    }

    @Test
    void controller_acceptsMessageTypes_andRendersTheNewMembers() throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messages\":[{\"key\":\"k\",\"value\":\"{\\\"m\\\":{},\\\"status\\\":[1]}\"}],"
                                + "\"messageTypes\":[{\"labelFrom\":\"firstKey\",\"idSource\":\"value\"}]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messages[0].messageType").value("m"))
                .andExpect(jsonPath("$.messages[0].messageTypeOrdinal").value(0))
                .andExpect(jsonPath("$.messages[0].fieldIssues.status").value("non_scalar"))
                .andExpect(jsonPath("$.typeHits[0].ordinal").value(0))
                .andExpect(jsonPath("$.typeHits[0].hits").value(1));
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messages\":[{\"value\":\"{}\"}],\"messageTypes\":[{\"labelFrom\":\"nope\",\"idSource\":\"value\"}]}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("messageTypes[0].labelFrom"));
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messages\":[{\"value\":\"{\\\"t\\\":\\\"a\\\"}\"},{\"value\":\"{\\\"t\\\":\\\"b\\\"}\"}],"
                                + "\"messageTypes\":[],\"suggest\":{\"kind\":\"messageType\"}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.suggestions[0].expression").value("$.t"))
                .andExpect(jsonPath("$.suggestions[0].labelFrom").value("value"))
                .andExpect(jsonPath("$.suggestions[0].entropy").value(1.0))
                .andExpect(jsonPath("$.suggestions[0].group").value("(all)"));
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messages\":[{\"value\":\"{}\"}],\"suggest\":{\"kind\":\"nope\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("suggest.kind"));
    }
}
