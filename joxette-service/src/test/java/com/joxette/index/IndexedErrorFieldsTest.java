package com.joxette.index;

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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexedErrorFieldsTest {

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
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

    static final List<IndexPreviewService.PreviewMessage> ONE = List.of(new IndexPreviewService.PreviewMessage(null, "{}", null));

    static IndexPreviewService.PreviewRequest matchers(IndexPreviewService.PreviewMatcher... m) {
        return new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(m)), ONE, null, null, null);
    }

    static IndexPreviewService.PreviewRequest fields(TopicIndexController.FieldRequest... f) {
        return new IndexPreviewService.PreviewRequest(List.of(f), null, ONE, null, null, null);
    }

    static Stream<Arguments> cases() {
        var ok = new IndexPreviewService.PreviewMatcher(null, "value", "$.a");
        var okField = new TopicIndexController.FieldRequest("a", "value", "$.a", "string", null);
        return Stream.of(
                Arguments.of(matchers(ok, new IndexPreviewService.PreviewMatcher(null, "value", null)), "entities.fixture[1].idExpression"),
                Arguments.of(matchers(new IndexPreviewService.PreviewMatcher(null, "body", "$.a")), "entities.fixture[0].idSource"),
                Arguments.of(matchers(ok, new IndexPreviewService.PreviewMatcher(null, "value", " $.a ")), "entities.fixture[1].idExpression"),
                Arguments.of(matchers(ok, new IndexPreviewService.PreviewMatcher(987654, null, "value", "$.b")), "entities.fixture[1].id"),
                Arguments.of(fields(okField, new TopicIndexController.FieldRequest("b", "value", "$..b", "string", null)), "fields[1].expression"),
                Arguments.of(fields(new TopicIndexController.FieldRequest("Bad", "value", "$.a", "string", null)), "fields[0].name"),
                Arguments.of(fields(okField, new TopicIndexController.FieldRequest("A", "value", "$.b", "string", null)), "fields[1].name"),
                Arguments.of(matchers(new IndexPreviewService.PreviewMatcher(null, "key", null),
                        new IndexPreviewService.PreviewMatcher(null, "key", null)), "entities.fixture[1]"),
                Arguments.of(fields(new TopicIndexController.FieldRequest("t", "value", "$.a", null, null)), "type"));
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("cases")
    void errorsNameTheListPosition(IndexPreviewService.PreviewRequest request, String field) {
        assertThatThrownBy(() -> service.preview("feed", request))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo(field));
    }
}
