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
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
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
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class IndexPreviewServiceTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    StreamQueryExecutor executor;
    IndexPreviewService service;
    MessageRouter router;
    ConfigRepository config;
    IndexConfigRepository index;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        index.replaceFields("feed", List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executor = new StreamQueryExecutor(((DuckDBConnection) conn).duplicate(), Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, router, new EntityIdExtractor(), executor, props);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 1, T0, T0, "k1",
                "{\"fixtureId\":\"1\",\"fixture\":{\"id\":\"2\"},\"status\":{\"o\":1}}".getBytes(StandardCharsets.UTF_8));
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 2, T0.plusSeconds(1), T0, "k2",
                "{\"fixture\":{\"id\":\"3\"},\"status\":\"LIVE\"}".getBytes(StandardCharsets.UTF_8));
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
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
    void sampling_needsAWindow_andAtMost2000() {
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null, null, null, 10)))
                .hasMessageContaining("from");
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                T0, T0.plusSeconds(1), 2001))).hasMessageContaining("2000");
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
    void anEntityOnlyTopic_needsSuppliedMessages() throws Exception {
        config.upsertTopic("feed", "entity_only", false);
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                T0, T0.plusSeconds(1), 5))).isInstanceOf(ValidationException.class).hasMessageContaining("supply messages");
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
                .andExpect(jsonPath("$.errors[0].field").value("name"));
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
}
