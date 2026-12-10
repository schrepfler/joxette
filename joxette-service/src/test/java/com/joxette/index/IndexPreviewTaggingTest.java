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
    }
}
