package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.SampleExpiredException;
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
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class IndexPreviewSampleIdTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;
    ConfigRepository config;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertTopic("other", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.createGeneralCassetteTable(conn, "other");
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 1, T0, T0, "k1", "{\"fixtureId\":\"1\"}".getBytes(StandardCharsets.UTF_8));
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    static IndexPreviewService.PreviewRequest latest() {
        return new IndexPreviewService.PreviewRequest(null, null, null, null, null, 500, "newest", null, null, null);
    }

    static IndexPreviewService.PreviewRequest withSample(String sampleId) {
        return new IndexPreviewService.PreviewRequest(null, null, null, null, null, null, null, sampleId, null, null);
    }

    @Test
    void aSampleIdEvaluatesTheSameMessagesAgain() throws Exception {
        IndexPreviewService.PreviewResponse first = service.preview("feed", latest());
        assertThat(first.sampleId()).isNotBlank();
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 2, T0.plusSeconds(1), T0, "k2",
                "{\"fixtureId\":\"2\"}".getBytes(StandardCharsets.UTF_8));

        IndexPreviewService.PreviewResponse again = service.preview("feed", withSample(first.sampleId()));

        assertThat(again.sampleId()).isEqualTo(first.sampleId());
        assertThat(again.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(1L);
        assertThat(again.sampledAt()).isEqualTo(first.sampledAt());
    }

    @Test
    void anUnknownSampleIdIs410() {
        assertThatThrownBy(() -> service.preview("feed", withSample("nope")))
                .isInstanceOfSatisfying(SampleExpiredException.class, e -> assertThat(e.reason()).isEqualTo("sample-expired"));
    }

    @Test
    void aSampleIdIsBoundToItsTopicAndSource() throws Exception {
        String id = service.preview("feed", latest()).sampleId();
        assertThatThrownBy(() -> service.preview("other", withSample(id)))
                .isInstanceOf(ValidationException.class).hasMessageContaining("sampleId");
        config.upsertTopic("feed", "entity_only", false);   // the source of "feed" is now its entity tables
        assertThatThrownBy(() -> service.preview("feed", withSample(id)))
                .isInstanceOf(ValidationException.class).hasMessageContaining("sampleId");
    }

    @Test
    void aSampleIdExcludesSamplingParameters() throws Exception {
        String id = service.preview("feed", latest()).sampleId();
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, null, id, null, null))).isInstanceOf(ValidationException.class).hasMessageContaining("sampleId");
    }

    @Test
    void controller_rendersAnUnknownSampleIdAs410WithItsReason() throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        mvc.perform(post("/topics/feed/index/preview").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sampleId\": \"nope\"}"))
                .andExpect(status().isGone())
                .andExpect(jsonPath("$.errorCode").value("ERR_SAMPLE_EXPIRED"))
                .andExpect(jsonPath("$.reason").value("sample-expired"));
    }

    @Test
    void suppliedMessagesGetNoSampleId() throws Exception {
        assertThat(service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage(null, "{}", null)), null, null, null)).sampleId()).isNull();
    }
}
