package com.joxette.replay;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.KafkaTopicAdmin;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.sink.kafka.KafkaRecordSinkFactory;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.replay.transform.TransformPresetRepository;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamFollowService;
import com.joxette.timeline.StreamQueryExecutor;
import com.joxette.timeline.StreamService;
import com.joxette.timeline.StreamTimelineController;
import com.joxette.timeline.TimelineRequests;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.RequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * {@code requestId} on {@code POST /cassettes/entities/{type}/sol-examples}, {@code .../sol-groups} and
 * {@code GET .../sol-hints}: the stream editor cancels a preview it
 * superseded with {@code POST /timeline/requests/{id}/cancel}, as the timeline reads do.
 */
class CassetteControllerSolExamplesCancelTest {

    static final SqlQuery SLOW = new SqlQuery(
            "SELECT sum(hash(a.range * b.range)) FROM range(200000) a, range(200000) b", List.of());
    static final String BODY = "{\"query\":\"match home\"}";

    Connection shared;
    DuckDBConnection executorBase;
    StreamQueryExecutor executor;
    final TimelineRequests requests = new TimelineRequests();
    final BackgroundTaskRegistry registry = new BackgroundTaskRegistry();
    final CountDownLatch entered = new CountDownLatch(1);
    SolMatchService solMatchService;
    MockMvc mvc;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = (DuckDBConnection) ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(30), 1);
        registry.start();

        solMatchService = mock(SolMatchService.class);
        when(solMatchService.matchAcrossEntities(eq("order"), any(), any(), any(), anyDouble(), anyInt(), anyInt()))
                .thenAnswer(inv -> {
                    entered.countDown();
                    executor.query(SLOW, rs -> rs.next());   // a page load on the solQueryExecutor
                    return null;
                });
        when(solMatchService.groups(eq("order"), any(), any(), any(), any(), anyDouble(), anyInt(), any(), any(), anyBoolean()))
                .thenAnswer(inv -> {
                    entered.countDown();
                    executor.query(SLOW, rs -> rs.next());
                    return null;
                });

        ObjectMapper mapper = new ObjectMapper();
        CassetteController controller = new CassetteController(
                mock(TopicReplayService.class), mock(EntityReplayService.class), mock(SseReplayHandler.class),
                mock(CassetteLifecycleService.class), mock(KafkaRecordSinkFactory.class),
                mock(ScheduledReplayService.class), mock(ReplayMetadataInjector.class),
                mock(TransformPresetRepository.class), new JoxetteProperties(), mapper,
                mock(SequenceMatchService.class), solMatchService, null, mock(FieldSuggestionsService.class),
                mock(CassetteRecordingBus.class), mock(KafkaTopicAdmin.class), mock(ConfigRepository.class),
                (ActorRef<ReplayCoordinatorActor.Cmd>) mock(ActorRef.class), (ActorSystem<Void>) mock(ActorSystem.class),
                Executors.newVirtualThreadPerTaskExecutor(), new StateFoldService(mapper), new DiffService(mapper),
                new TimelineService(), new PortraitService(), mock(com.joxette.streams.SolIndexFields.class));
        controller.setTimelineRequests(requests);
        com.joxette.streams.hints.SolHintsService hints = mock(com.joxette.streams.hints.SolHintsService.class);
        when(hints.hints(eq("order"), any(), any())).thenAnswer(inv -> {
            entered.countDown();
            executor.query(SLOW, rs -> rs.next());
            return null;
        });
        controller.setSolHintsService(hints);
        StreamTimelineController timeline = new StreamTimelineController(mock(StreamService.class),
                mock(StreamFollowService.class), registry, new JoxetteProperties(), null, requests, null);
        mvc = MockMvcBuilders.standaloneSetup(controller, timeline)
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @AfterEach
    void tearDown() throws Exception {
        registry.stop();
        executor.close();
        executorBase.close();
        shared.close();
    }

    private static RequestBuilder examples(String requestId) {
        return preview("sol-examples", requestId);
    }

    private static RequestBuilder preview(String endpoint, String requestId) {
        String path = "/cassettes/entities/order/" + endpoint;
        var rb = endpoint.equals("sol-hints") ? get(path)
                : post(path).contentType(MediaType.APPLICATION_JSON).content(BODY);
        return requestId == null ? rb : rb.param("requestId", requestId);
    }

    private CompletableFuture<MockHttpServletResponse> async(RequestBuilder rb) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return mvc.perform(rb).andReturn().getResponse();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    @ParameterizedTest
    @CsvSource({"sol-examples", "sol-groups", "sol-hints"})
    void aCancelledPreviewEndsWith503RequestCancelled(String endpoint) throws Exception {
        UUID id = UUID.randomUUID();
        CompletableFuture<MockHttpServletResponse> pending = async(preview(endpoint, id.toString()));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(requests.size()).isEqualTo(1);

        assertThat(mvc.perform(post("/timeline/requests/" + id + "/cancel")).andReturn().getResponse().getStatus())
                .isEqualTo(204);

        MockHttpServletResponse r = pending.get(10, TimeUnit.SECONDS);
        assertThat(r.getStatus()).isEqualTo(503);
        assertThat(r.getContentAsString()).contains("\"errorCode\":\"ERR_REQUEST_CANCELLED\"");
        assertThat(requests.size()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"not-a-uuid", "1-1-1-1-1"})
    void aMalformedRequestIdIs400(String value) throws Exception {
        MockHttpServletResponse r = mvc.perform(examples(value)).andReturn().getResponse();
        assertThat(r.getStatus()).isEqualTo(400);
        assertThat(r.getContentAsString()).contains("\"field\":\"requestId\"");
        assertThat(entered.getCount()).isEqualTo(1);   // never ran
    }
}
