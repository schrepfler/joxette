package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.StreamQueryExecutor;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.LoggerFactory;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.AbstractList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class IndexPreviewServiceTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;
    IndexPreviewService service;
    MessageRouter router;
    ConfigRepository config;
    IndexConfigRepository index;
    JoxetteProperties props;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        index.replaceFields("feed", List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 1, T0, T0, "k1",
                "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"2\"},\"status\":{\"o\":1}}".getBytes(StandardCharsets.UTF_8));
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 2, T0.plusSeconds(1), T0, "k2",
                "{\"fixture\":{\"id\":\"3\"},\"status\":\"LIVE\"}".getBytes(StandardCharsets.UTF_8));
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    long currentMatcherId() {
        return router.snapshot().plan("feed").entities().getFirst().matchers().getFirst().id();
    }

    @Test
    void sampledMessages_withACandidateMatcherList_reportConflictsHitsAndSkips() throws Exception {
        var request = new IndexPreviewService.PreviewRequest(null,
                Map.of("fixture", List.of(new IndexPreviewService.PreviewMatcher(null, "value", "$.fixtureId"),
                        new IndexPreviewService.PreviewMatcher(null, "value", "$.fixture.id"))),
                null, T0, T0.plusSeconds(60), 10);

        IndexPreviewService.PreviewResponse r = service.preview("feed", request);

        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(2L, 1L);
        IndexPreviewService.MessageResult first = r.messages().get(1);
        assertThat(first.entities()).containsEntry("fixture", "1");
        assertThat(first.matched()).as("candidate matchers without ids").isEmpty();
        assertThat(first.skipped()).containsExactly("status");
        assertThat(first.conflicts()).containsExactly(new IndexPreviewService.ConflictView("fixture", 0, "1", 1, "2"));
        assertThat(first.timestamp()).isEqualTo(T0);
        assertThat(r.messages().getFirst().fields()).containsEntry("status", "LIVE");
        assertThat(r.matcherHits()).containsExactlyInAnyOrder(new IndexPreviewService.MatcherHits("fixture", 0, 1),
                new IndexPreviewService.MatcherHits("fixture", 1, 1));
        assertThat(r.fieldSkips()).containsEntry("status", 1L);
        assertThat(r.stamp()).isNotEqualTo(router.snapshot().plan("feed").stamp());
        assertThat(r.truncated()).isFalse();
        assertThat(r.truncatedReason()).isNull();
        assertThat(r.currentPlanUsable()).isTrue();
        assertThat(r.warnings()).isEmpty();
        assertThat(first.indexFailed()).isFalse();
    }

    @Test
    void suppliedMessages_useTheCurrentConfig_andNothingIsWritten() throws Exception {
        String before = dump();
        var request = new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage("k", "{\"fixtureId\":\"9\",\"status\":\"OPEN\"}",
                        List.of(new IndexPreviewService.PreviewHeader("h", "v")))), null, null, null);

        IndexPreviewService.PreviewResponse r = service.preview("feed", request);

        assertThat(r.stamp()).isEqualTo(router.snapshot().plan("feed").stamp());
        assertThat(r.messages().getFirst().entities()).containsEntry("fixture", "9");
        assertThat(r.messages().getFirst().matched()).containsEntry("fixture", currentMatcherId());
        assertThat(r.messages().getFirst().fields()).containsEntry("status", "OPEN");
        assertThat(dump()).as("config tables, matchers, fields and stamp registry unchanged").isEqualTo(before);
    }

    @Test
    void aCandidateMatcherWithAnExistingId_keepsItsIdentity_inMatchedAndTheStamp() throws Exception {
        String before = dump();
        int id = (int) currentMatcherId();
        var request = new IndexPreviewService.PreviewRequest(null,
                Map.of("fixture", List.of(new IndexPreviewService.PreviewMatcher(null, "value", "$.fixture.id"),
                        new IndexPreviewService.PreviewMatcher(id, null, "value", "$.fixtureId"))),
                List.of(new IndexPreviewService.PreviewMessage(null, "{\"fixtureId\":\"9\"}", null),
                        new IndexPreviewService.PreviewMessage(null, "{\"fixture\":{\"id\":\"4\"}}", null)),
                null, null, null);

        IndexPreviewService.PreviewResponse r = service.preview("feed", request);

        assertThat(r.messages().get(0).matched()).containsEntry("fixture", (long) id);
        assertThat(r.messages().get(1).entities()).containsEntry("fixture", "4");
        assertThat(r.messages().get(1).matched()).as("the matcher without an id records none").isEmpty();
        assertThat(r.matcherHits()).containsExactly(new IndexPreviewService.MatcherHits("fixture", 0, 1),
                new IndexPreviewService.MatcherHits("fixture", 1, 1));
        TopicIndexPlan reordered = TopicIndexPlan.build("feed", List.of(new TopicIndexPlan.EntityRule("fixture",
                List.of(new MatcherConfig(null, null, null, IdSource.VALUE, "$.fixture.id"),
                        new MatcherConfig(id, null, null, IdSource.VALUE, "$.fixtureId")))),
                router.snapshot().plan("feed").fields());
        assertThat(r.stamp()).isEqualTo(reordered.stamp());
        assertThat(index.listStamps("feed")).extracting(IndexConfigRepository.StampRow::stamp).doesNotContain(r.stamp());
        assertThat(dump()).isEqualTo(before);
    }

    @Test
    void anEntityTypeMappedToAnEmptyList_isRemovedFromTheCandidate() throws Exception {
        var request = new IndexPreviewService.PreviewRequest(List.of(), Map.of("fixture", List.of()),
                List.of(new IndexPreviewService.PreviewMessage(null, "{\"fixtureId\":\"9\",\"status\":\"x\"}", null)),
                null, null, null);

        IndexPreviewService.PreviewResponse r = service.preview("feed", request);

        assertThat(r.messages().getFirst().entities()).isEmpty();
        assertThat(r.messages().getFirst().fields()).isEmpty();
        assertThat(r.matcherHits()).isEmpty();
        assertThat(r.stamp()).isEqualTo(TopicIndexPlan.empty("feed").stamp());
    }

    @Test
    void aTopicWithoutARecordedTable_samplesNothing() throws Exception {
        config.upsertTopic("quiet", "general", false);

        IndexPreviewService.PreviewResponse r = service.preview("quiet",
                new IndexPreviewService.PreviewRequest(null, null, null, T0, T0.plusSeconds(1), 5));

        assertThat(r.messages()).isEmpty();
    }

    @Test
    void anUnknownTopic_is404() {
        assertThatThrownBy(() -> service.preview("nope", new IndexPreviewService.PreviewRequest(null, null,
                List.of(), null, null, null))).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void sampling_withoutAWindowTakesTheNewest_evenNeedsAWindow_andAtMost2000() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, "newest", null, null, null));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(2L, 1L);
        assertThat(r.windowTotal()).isNull();
        assertThat(r.sampledFrom()).isEqualTo("general");
        assertThat(r.sampledAt()).isNotNull();
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, "even", null, null, null))).hasMessageContaining("from");
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                T0, T0.plusSeconds(1), 2001))).hasMessageContaining("2000");
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, "random", null, null, null))).hasMessageContaining("spread");
    }

    @Test
    void evenSampling_reportsTheWindowsRows_andEveryMessageCarriesItsWinnerAndStoredType() throws Exception {
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 3, T0.plusSeconds(2), T0, "k3",
                "{\"fixtureId\":\"7\"}".getBytes(StandardCharsets.UTF_8), "marketSet");
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                T0, T0.plusSeconds(60), 2000, "even", null, null, null));
        assertThat(r.windowTotal()).isEqualTo(3L);
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(1L, 2L, 3L);
        IndexPreviewService.MessageResult third = r.messages().get(2);
        assertThat(third.winners()).containsEntry("fixture", 0);
        assertThat(third.stored().messageType()).isEqualTo("marketSet");
        assertThat(third.storedIn()).isNull();
    }

    @Test
    void suppliedMessagesHaveNoStoredView() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage(null, "{\"fixtureId\":\"9\"}", null)), null, null, null));
        assertThat(r.messages().getFirst().stored()).isNull();
        assertThat(r.sampledFrom()).isNull();
        assertThat(r.messages().getFirst().winners()).containsEntry("fixture", 0);
    }

    static Stream<Arguments> invalidRequests() {
        var ok = List.of(new IndexPreviewService.PreviewMessage(null, "{}", null));
        List<TopicIndexController.FieldRequest> withNull = new ArrayList<>();
        withNull.add(null);
        List<IndexPreviewService.PreviewMessage> tooMany = Collections.nCopies(101, ok.getFirst());
        return Stream.of(
                Arguments.of("too many messages", new IndexPreviewService.PreviewRequest(null, null, tooMany, null, null, null), "100"),
                Arguments.of("null field entry", new IndexPreviewService.PreviewRequest(withNull, null, ok, null, null, null), "null"),
                Arguments.of("bad field path", new IndexPreviewService.PreviewRequest(List.of(
                        new TopicIndexController.FieldRequest("a", "value", "$..x", "string", null)), null, ok, null, null, null), "$..x"),
                Arguments.of("bad entity type", new IndexPreviewService.PreviewRequest(null, Map.of("Bad-Type", List.of(
                        new IndexPreviewService.PreviewMatcher(null, "value", "$.a"))), ok, null, null, null), "entity type"),
                Arguments.of("bad id source", new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(
                        new IndexPreviewService.PreviewMatcher(null, "body", "$.a"))), ok, null, null, null), "body"),
                Arguments.of("missing expression", new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(
                        new IndexPreviewService.PreviewMatcher(null, "value", null))), ok, null, null, null), "expression"),
                Arguments.of("unknown matcher id", new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(
                        new IndexPreviewService.PreviewMatcher(987654, null, "value", "$.a"))), ok, null, null, null), "987654"),
                Arguments.of("null matcher", new IndexPreviewService.PreviewRequest(null, Map.of("fixture",
                        Collections.singletonList(null)), ok, null, null, null), "null"),
                Arguments.of("sample 0", new IndexPreviewService.PreviewRequest(null, null, null, T0, T0.plusSeconds(1), 0), "sample"),
                Arguments.of("messages and a window", new IndexPreviewService.PreviewRequest(null, null, ok, null, null, 5), "not both"),
                Arguments.of("bad suggest type", suggesting("Bad-Type", ok), "suggest.type"),
                Arguments.of("from after to", new IndexPreviewService.PreviewRequest(null, null, null, T0.plusSeconds(1), T0, 5), "from"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidRequests")
    void invalidRequests_are400s(String name, IndexPreviewService.PreviewRequest request, String detail) {
        assertThatThrownBy(() -> service.preview("feed", request))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(detail);
    }

    @Test
    void duplicateMatcherIds_are400s() {
        int id = (int) currentMatcherId();
        var request = new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(
                new IndexPreviewService.PreviewMatcher(id, null, "value", "$.a"),
                new IndexPreviewService.PreviewMatcher(id, null, "value", "$.b"))),
                List.of(), null, null, null);
        assertThatThrownBy(() -> service.preview("feed", request)).isInstanceOf(ValidationException.class)
                .hasMessageContaining("more than once");
    }

    @Test
    void anEntityOnlyTopic_isSampledFromItsEntityTables_onePerPosition() throws Exception {
        config.upsertTopic("feed", "entity_only", false);
        config.upsertEntityType("market", 16);
        config.upsertSource("market", "feed", "entity_only", List.of(new MatcherConfig(null, IdSource.VALUE, "$.marketId")));
        DuckDBTestSupport.createEntityTable(conn, "fixture");
        DuckDBTestSupport.createEntityTable(conn, "market");
        byte[] v = "{\"fixtureId\":\"1\",\"marketId\":\"m\"}".getBytes(StandardCharsets.UTF_8);
        DuckDBTestSupport.insertEntityRow(conn, "fixture", "1", 0, "fx", "feed", 0, 10, T0, T0, "k", v);   // stored in both types
        DuckDBTestSupport.insertEntityRow(conn, "market", "m", 0, "mk", "feed", 0, 10, T0, T0, "k", v);
        DuckDBTestSupport.insertEntityRow(conn, "market", "m", 0, "mk", "feed", 0, 11, T0.plusSeconds(1), T0, "k", v);
        DuckDBTestSupport.insertEntityRow(conn, "market", "m", 0, "mk", "other", 0, 12, T0.plusSeconds(2), T0, "k", v);
        DuckDBTestSupport.createEntityTable(conn, "zone");   // a type the topic no longer feeds: not sampled
        DuckDBTestSupport.insertEntityRow(conn, "zone", "z", 0, null, "feed", 0, 13, T0.plusSeconds(3), T0, "k", v);

        IndexPreviewService.PreviewResponse even = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, T0, T0.plusSeconds(60), 100, "even", null, null, null));
        assertThat(even.sampledFrom()).isEqualTo("entity");
        assertThat(even.windowTotal()).as("rows of the topic in its types' tables").isEqualTo(3L);
        assertThat(even.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(10L, 11L);
        assertThat(even.messages().get(1).storedIn()).isEqualTo("market");
        assertThat(even.messages().get(0).storedIn()).as("same recorded_at in both types: the lowest type name").isEqualTo("fixture");
        assertThat(even.messages().get(0).stored().messageType()).as("entity rows carry no general label").isNull();

        IndexPreviewService.PreviewResponse newest = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, 100, "newest", null, null, null));
        assertThat(newest.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(11L, 10L);
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource({"general, general", "both, general", "entity_only, entity"})
    void theSampleSourceKindFollowsTheMode(String mode, String kind) throws Exception {
        config.upsertTopic("feed", mode, false);
        assertThat(IndexPreviewService.sourceKind(config.findTopic("feed").orElseThrow())).isEqualTo(kind);
    }

    @Test
    void anEntityOnlyTopicFeedingNoTypeSamplesNothing() throws Exception {
        config.upsertTopic("lonely", "entity_only", false);
        IndexPreviewService.PreviewResponse r = service.preview("lonely", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, 10, "newest", null, null, null));
        assertThat(r.messages()).isEmpty();
        assertThat(r.sampledFrom()).isEqualTo("entity");
    }

    @Test
    void controller_bindsTheJsonBody_andRendersValidationAs400ProblemDetail() throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        long id = currentMatcherId();

        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON).content("""
                        {"entities": {"fixture": [{"id": %d, "idSource": "value", "idExpression": "$.fixtureId"}]},
                         "messages": [{"key": "k", "value": "{\\"fixtureId\\":\\"7\\",\\"status\\":\\"A\\"}",
                                       "headers": [{"key": "h", "value": "v"}]}]}
                        """.formatted(id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messages[0].entities.fixture").value("7"))
                .andExpect(jsonPath("$.messages[0].matched.fixture").value(id))
                .andExpect(jsonPath("$.messages[0].fields.status").value("A"))
                .andExpect(jsonPath("$.stamp").value(router.snapshot().plan("feed").stamp()));

        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"fields\": [{\"name\": \"Bad\", \"source\": \"value\", \"expression\": \"$.a\", \"type\": \"string\"}],"
                                + " \"messages\": []}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("fields[0].name"));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "sample above the cap | {\"sample\": 2001}                        | sample",
            "sample zero          | {\"sample\": 0, \"spread\": \"newest\"}   | sample",
            "unknown spread       | {\"spread\": \"random\"}                  | spread",
            "even without window  | {\"spread\": \"even\", \"sample\": 5}    | from",
            "from before year 1   | {\"from\": \"-300000-01-01T00:00:00Z\", \"to\": \"2026-01-01T00:00:00Z\"} | from",
            "to after year 9999   | {\"from\": \"2026-01-01T00:00:00Z\", \"to\": \"+300000-01-01T00:00:00Z\"} | to",
            "only an extreme to   | {\"spread\": \"newest\", \"from\": \"2026-01-01T00:00:00Z\", \"to\": \"+10000-01-01T00:00:00Z\"} | to",
            "sampleId and sample  | {\"sampleId\": \"abc\", \"sample\": 5}     | sampleId",
            "messages and sampleId | {\"sampleId\": \"abc\", \"messages\": []} | messages"})
    void controller_rendersBadSamplingBoundsAs400s(String name, String body, String field) throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value(field));
    }

    @Test
    void controller_bindsTheSamplingMembers() throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sample\": 1, \"spread\": \"newest\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messages.length()").value(1))
                .andExpect(jsonPath("$.messages[0].offset").value(2))
                .andExpect(jsonPath("$.messages[0].winners").isMap())   // offset 2 has no $.fixtureId
                .andExpect(jsonPath("$.sampledFrom").value("general"));
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"from\": \"%s\", \"to\": \"%s\", \"sample\": 10, \"spread\": \"even\"}"
                                .formatted(T0, T0.plusSeconds(60))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.windowTotal").value(2))
                .andExpect(jsonPath("$.messages[0].offset").value(1))
                .andExpect(jsonPath("$.messages[0].winners.fixture").value(0));
    }

    static IndexPreviewService.PreviewRequest suggesting(String type, List<IndexPreviewService.PreviewMessage> msgs) {
        return new IndexPreviewService.PreviewRequest(null, null, msgs, null, null, null, null, null, null,
                new IndexPreviewService.SuggestRequest(type, null));
    }

    @Test
    void suggest_listsIdFieldsOfUncoveredMessages_rankedByAgreementWithTheDraft() throws Exception {
        List<IndexPreviewService.PreviewMessage> msgs = new java.util.ArrayList<>();
        for (int i = 0; i < 6; i++) msgs.add(new IndexPreviewService.PreviewMessage(null,
                "{\"fixtureId\":\"f" + i + "\",\"ref\":\"f" + i + "\"}", null));
        for (int i = 0; i < 6; i++) msgs.add(new IndexPreviewService.PreviewMessage("k" + i,
                "{\"ref\":\"r" + i + "\",\"live\":true}", null));

        IndexPreviewService.PreviewResponse r = service.preview("feed", suggesting("fixture", msgs));

        assertThat(r.suggestionsTruncated()).isFalse();
        assertThat(r.suggestions()).extracting(IndexPreviewService.Suggestion::source, IndexPreviewService.Suggestion::expression)
                .containsExactly(tuple("value", "$.ref"), tuple("key", null));   // $.fixtureId is the stored matcher
        assertThat(r.suggestions().getFirst().agreesWith()).isEqualTo(new IndexPreviewService.Agreement(0, 6, 6));
        assertThat(r.suggestions().getFirst().group()).isEqualTo(PreviewSuggester.NO_TYPE);
        assertThat(r.suggestionsCapped()).isFalse();
    }

    /** Runs {@code hook} once, on the third clock read made by {@code evaluate} on the calling thread. */
    static final class HookedClock extends Clock {
        final Thread owner = Thread.currentThread();
        final java.util.concurrent.atomic.AtomicInteger evaluateReads = new java.util.concurrent.atomic.AtomicInteger();
        volatile Runnable hook;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() {
            if (Thread.currentThread() == owner && StackWalker.getInstance().walk(f -> f.anyMatch(x ->
                    x.getMethodName().equals("evaluate") && x.getClassName().equals(IndexPreviewService.class.getName())))
                    && evaluateReads.incrementAndGet() == 3) {
                hook.run();
            }
            return Instant.EPOCH;
        }
    }

    @Test
    void aNewerRequestOfTheSession_supersedesAnEvaluationWithTheSuggesterAttached() throws Exception {
        HookedClock clock = new HookedClock();
        var service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props,
                clock, IndexPreviewService.EVALUATION_BUDGET, IndexPreviewService.MAX_SAMPLE_BYTES);
        String session = java.util.UUID.randomUUID().toString();
        List<IndexPreviewService.PreviewMessage> msgs = IntStream.range(0, 3)
                .mapToObj(i -> new IndexPreviewService.PreviewMessage("k" + i, "{\"ref\":\"r" + i + "\"}", null)).toList();
        java.util.concurrent.atomic.AtomicReference<IndexPreviewService.PreviewResponse> newer = new java.util.concurrent.atomic.AtomicReference<>();
        // reads: start, before message 0, before message 1 (message 0 is in the suggester): the newer request starts then
        clock.hook = () -> {
            Thread t = Thread.ofVirtual().start(() -> {
                try {
                    newer.set(service.preview("feed", suggesting("fixture", msgs), session));
                } catch (java.sql.SQLException e) {
                    throw new IllegalStateException(e);
                }
            });
            try {
                t.join();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        };

        assertThatThrownBy(() -> service.preview("feed", suggesting("fixture", msgs), session))
                .isInstanceOfSatisfying(com.joxette.api.error.ConflictException.class,
                        e -> assertThat(e.reason()).isEqualTo("superseded"));
        assertThat(newer.get().suggestions()).extracting(IndexPreviewService.Suggestion::expression).contains("$.ref");
    }

    @Test
    void withoutSuggest_thereAreNoSuggestions() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage("k", "{\"ref\":\"r\"}", null)), null, null, null));
        assertThat(r.suggestions()).isEmpty();
        assertThat(r.suggestionsTruncated()).isFalse();
    }

    @Test
    void suggest_isSkippedWhenLessThanASecondOfTheBudgetIsLeft() throws Exception {
        // ticking clock: start 0 s, checks at 1 s and 2 s, the final read at 3 s leaves 0.5 s of a 3.5 s budget
        var bounded = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props,
                new TickingClock(), Duration.ofMillis(3500), IndexPreviewService.MAX_SAMPLE_BYTES);
        List<IndexPreviewService.PreviewMessage> msgs = IntStream.range(0, 2)
                .mapToObj(i -> new IndexPreviewService.PreviewMessage("k" + i, "{\"ref\":\"r" + i + "\"}", null)).toList();

        IndexPreviewService.PreviewResponse r = bounded.preview("feed", suggesting("fixture", msgs));

        assertThat(r.truncated()).isFalse();
        assertThat(r.suggestionsTruncated()).isTrue();
        assertThat(r.suggestions()).isEmpty();
    }

    @Test
    void manySuppliedMessages_upToTheCap_areAllEvaluated() throws Exception {
        List<IndexPreviewService.PreviewMessage> msgs = IntStream.range(0, IndexPreviewService.MAX_MESSAGES)
                .mapToObj(i -> new IndexPreviewService.PreviewMessage(null, "{\"fixtureId\":\"" + i + "\"}", null)).toList();
        IndexPreviewService.PreviewResponse r = service.preview("feed",
                new IndexPreviewService.PreviewRequest(null, null, msgs, null, null, null));
        assertThat(r.messages()).hasSize(100);
        assertThat(r.matcherHits()).containsExactly(new IndexPreviewService.MatcherHits("fixture", 0, 100));
        assertThat(r.fieldSkips()).isEmpty();
    }

    /** A clock that advances one second each time it is read. */
    static final class TickingClock extends Clock {
        final AtomicLong millis = new AtomicLong();
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(millis.getAndAdd(1000)); }
    }

    @Test
    void evaluation_stopsAtTheTimeBudget_andSaysSo() throws Exception {
        var bounded = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props,
                new TickingClock(), Duration.ofSeconds(3), IndexPreviewService.MAX_SAMPLE_BYTES);
        List<IndexPreviewService.PreviewMessage> msgs = IntStream.range(0, 5)
                .mapToObj(i -> new IndexPreviewService.PreviewMessage(null, "{\"fixtureId\":\"" + i + "\"}", null)).toList();

        IndexPreviewService.PreviewResponse r = bounded.preview("feed", new IndexPreviewService.PreviewRequest(null, null, msgs, null, null, null));

        // start read at 0 s; checks at 1 s and 2 s pass, the one at 3 s hits the budget
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(0L, 1L);
        assertThat(r.truncated()).isTrue();
        assertThat(r.truncatedReason()).isEqualTo("time");
        assertThat(r.matcherHits()).containsExactly(new IndexPreviewService.MatcherHits("fixture", 0, 2));
    }

    @Test
    void sampling_stopsAtTheByteCap_andSaysSo() throws Exception {
        var bounded = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props,
                Clock.systemUTC(), IndexPreviewService.EVALUATION_BUDGET, 10);

        IndexPreviewService.PreviewResponse r = bounded.preview("feed",
                new IndexPreviewService.PreviewRequest(null, null, null, T0, T0.plusSeconds(60), 10));

        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(2L);
        assertThat(r.truncated()).isTrue();
        assertThat(r.truncatedReason()).isEqualTo("bytes");
    }

    @Test
    void aTopicWhosePlanFailed_previewsItsStoredConfig_andSaysThePlanIsUnusable() throws Exception {
        IndexConfigRepository failing = new IndexConfigRepository(conn, props) {
            @Override
            public void registerStamp(String stamp, String topic, String canonicalConfig) throws SQLException {
                throw new SQLException("simulated registration failure");
            }
        };
        config.upsertTopic("feed2", "both", false);
        config.upsertSource("fixture", "feed2", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fid")));
        MessageRouter failed = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()),
                failing, props);
        assertThat(failed.snapshot().plan("feed2").isEmpty()).as("precondition: no usable plan").isTrue();
        var s = new IndexPreviewService(config, failing, failed, new EntityIdExtractor(), executor, props);

        IndexPreviewService.PreviewResponse r = s.preview("feed2", new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage(null, "{\"fid\":\"5\"}", null)), null, null, null));

        assertThat(r.currentPlanUsable()).isFalse();
        assertThat(r.messages().getFirst().entities()).containsEntry("fixture", "5");
        long storedId = config.listMatchers("fixture", "feed2").getFirst().id();
        assertThat(r.messages().getFirst().matched()).containsEntry("fixture", storedId);
        assertThat(r.stamp()).isNotEqualTo(TopicIndexPlan.empty("feed2").stamp());
    }

    @Test
    void aMetadataBuildThatThrows_isFlaggedPerMessage_withoutTheIngestWarn() {
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(MessageIndexer.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        List<KafkaMessage.Header> exploding = new AbstractList<>() {
            @Override public KafkaMessage.Header get(int i) { throw new IllegalStateException("boom"); }
            @Override public int size() { throw new IllegalStateException("boom"); }
        };
        TopicIndexPlan plan = TopicIndexPlan.build("feed", List.of(new TopicIndexPlan.EntityRule("fixture",
                List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")))),
                List.of(new IndexedFieldConfig("typeId", IdSource.HEADER, "x-type", IndexedFieldType.STRING)));
        try {
            IndexPreviewService.Evaluated ev = service.evaluate(plan, List.of(new KafkaMessage("feed", 0, 0, 0, null,
                    "{\"fixtureId\":\"1\"}".getBytes(StandardCharsets.UTF_8), exploding)));

            assertThat(ev.messages().getFirst().indexFailed()).isTrue();
            assertThat(ev.messages().getFirst().entities()).containsEntry("fixture", "1");
            assertThat(appender.list).filteredOn(e -> e.getLevel() == Level.WARN).isEmpty();
        } finally {
            logger.detachAppender(appender);
        }
    }

    interface Setup {
        void apply(IndexPreviewServiceTest t) throws Exception;
    }

    static Stream<Arguments> warnings() {
        var msg = List.of(new IndexPreviewService.PreviewMessage(null, "{}", null));
        return Stream.of(
                Arguments.of("type change on the topic", (Setup) t -> {}, "feed",
                        new IndexPreviewService.PreviewRequest(List.of(new TopicIndexController.FieldRequest("status", "value",
                                "$.status", "long", null)), null, msg, null, null, null), "fields.status", "was declared string"),
                Arguments.of("type differs from a sibling topic", (Setup) t -> {
                            t.config.upsertTopic("feed2", "both", false);
                            t.config.upsertSource("fixture", "feed2", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fid")));
                            t.index.replaceFields("feed2", List.of(new IndexedFieldConfig("sportId", IdSource.VALUE, "$.s", IndexedFieldType.LONG)));
                        }, "feed",
                        new IndexPreviewService.PreviewRequest(List.of(new TopicIndexController.FieldRequest("sportId", "value",
                                "$.sportId", "string", null)), null, msg, null, null, null), "fields.sportId", "feed2"),
                Arguments.of("entities on a general topic", (Setup) t -> t.config.upsertTopic("plain", "general", false), "plain",
                        new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(
                                new IndexPreviewService.PreviewMatcher(null, "value", "$.fixtureId"))), msg, null, null, null),
                        "entities", "writes no entity rows"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("warnings")
    void writeRefusals_areNonFatalWarnings(String name, Setup setup, String topic, IndexPreviewService.PreviewRequest request,
                                           String field, String reason) throws Exception {
        setup.apply(this);

        IndexPreviewService.PreviewResponse r = service.preview(topic, request);

        assertThat(r.warnings()).singleElement().satisfies(w -> {
            assertThat(w.field()).isEqualTo(field);
            assertThat(w.reason()).contains(reason);
        });
        assertThat(r.messages()).hasSize(1);
    }

    @Test
    void theResponseEchoesTheIngestSettings() throws Exception {
        props.getIndex().setEnabled(true);
        props.getIndex().setConflictCheck(JoxetteProperties.Index.ConflictCheck.SAMPLED);

        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                List.of(), null, null, null));

        assertThat(r.indexEnabled()).isTrue();
        assertThat(r.conflictCheck()).isEqualTo("sampled");
    }

    /** Every config/registry table's rows, as text: the "nothing written" check. */
    private String dump() throws Exception {
        StringBuilder sb = new StringBuilder();
        try (Statement st = conn.createStatement();
             ResultSet tables = st.executeQuery("SELECT database_name, schema_name, table_name FROM duckdb_tables() "
                     + "ORDER BY ALL")) {
            List<String> names = new ArrayList<>();
            while (tables.next()) names.add(tables.getString(1) + "." + tables.getString(2) + "." + tables.getString(3));
            for (String t : names) {
                try (Statement s2 = conn.createStatement(); ResultSet rs = s2.executeQuery("SELECT * FROM " + t + " ORDER BY ALL")) {
                    int cols = rs.getMetaData().getColumnCount();
                    sb.append(t).append('\n');
                    while (rs.next()) {
                        for (int i = 1; i <= cols; i++) sb.append(rs.getString(i)).append('|');
                        sb.append('\n');
                    }
                }
            }
        }
        return sb.toString();
    }

    @ParameterizedTest(name = "session \"{0}\" is a 400")
    @CsvSource({"not a uuid!", "abc-123", "0b9c6a8e-3f7e-4c7a-9f63-1b2a3c4d5e6", "0b9c6a8e3f7e4c7a9f631b2a3c4d5e6f"})
    void aMalformedSessionIdIs400(String session) {
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, List.of(),
                null, null, null), session)).isInstanceOf(ValidationException.class).hasMessageContaining("Session");
    }

    @Test
    void aSessionSharesNothingAcrossTopics() throws Exception {
        config.upsertTopic("feed2", "general", false);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed2");
        DuckDBTestSupport.insertCassetteRow(conn, "feed2", 0, 7, T0, T0, "k7",
                "{\"fixtureId\":\"7\"}".getBytes(StandardCharsets.UTF_8));
        var latest = new IndexPreviewService.PreviewRequest(null, null, null, null, null, 10);
        String session = "0b9c6a8e-3f7e-4c7a-9f63-1b2a3c4d5e6f";

        assertThat(service.preview("feed", latest, session).messages()).extracting(IndexPreviewService.MessageResult::offset)
                .containsExactly(2L, 1L);
        assertThat(service.preview("feed2", latest, session).messages()).extracting(IndexPreviewService.MessageResult::offset)
                .containsExactly(7L);
    }
}
