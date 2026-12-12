package com.joxette.timeline;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

/** {@code requestId} and {@code POST /timeline/requests/{id}/cancel}: the browser cancels a query it abandoned. */
@ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamTimelineCancelTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    static final String DENSITY = "/timeline/density?topics=orders.events&lanesBy=topic&step=60"
            + "&from=2026-12-06T10:00:00Z&to=2026-12-06T11:00:00Z";

    Connection shared;
    DuckDBConnection executorBase;
    /** One slot, so a blocker holding it keeps every request's first statement queued. */
    StreamQueryExecutor executor;
    BackgroundTaskRegistry registry = new BackgroundTaskRegistry();
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    TimelineRequests requests = new TimelineRequests();
    CancelToken blockerToken = new CancelToken();
    CompletableFuture<Void> blocker;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = (DuckDBConnection) ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(30), 1);
        DuckDBTestSupport.createGeneralCassetteTable(shared, "orders.events");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.events', 'general', false)");
        }
        for (int i = 0; i < 20; i++) {
            DuckDBTestSupport.insertCassetteRow(shared, "orders.events", 0, i, T0.plusSeconds(i), T0.plusSeconds(i),
                    "k" + i, ("{\"n\":" + i + "}").getBytes(StandardCharsets.UTF_8), "Created");
        }
        registry.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        blockerToken.cancel();
        if (blocker != null) blocker.handle((v, t) -> null).get(10, TimeUnit.SECONDS);
        registry.stop();
        executor.close();
        executorBase.close();
        shared.close();
    }

    private MockMvc mvc(boolean serverTiming) {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of());
        StreamSql sql = new StreamSql();
        StreamService service = new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router));
        JoxetteProperties props = new JoxetteProperties();
        props.getTimeline().setServerTiming(serverTiming);
        JsonMapper json = StreamTimelineServerTimingTest.appMapper();
        return MockMvcBuilders.standaloneSetup(new StreamTimelineController(service, mock(StreamFollowService.class), registry,
                        props, json, requests, new JoxetteMetrics(meters)))
                .setMessageConverters(new org.springframework.http.converter.ByteArrayHttpMessageConverter(),
                        new org.springframework.http.converter.json.JacksonJsonHttpMessageConverter(json))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    /** Holds the executor's only slot until {@link #blockerToken} is cancelled. */
    private void holdThePool() {
        blocker = CompletableFuture.runAsync(() -> {
            try {
                executor.query(StreamQueryExecutorTest.SLOW, rs -> rs.next(), Deadline.in(Duration.ofSeconds(30)), blockerToken);
            } catch (RuntimeException expected) {
                // cancelled at tear-down or by the test
            }
        });
        await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);
    }

    private CompletableFuture<MockHttpServletResponse> async(MockMvc mvc, org.springframework.test.web.servlet.RequestBuilder rb) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return mvc.perform(rb).andReturn().getResponse();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    private double cancelled(String endpoint) {
        Counter c = meters.find("joxette.timeline.requests.cancelled").tag("endpoint", endpoint).counter();
        return c == null ? 0 : c.count();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> body(MockHttpServletResponse r) throws Exception {
        return StreamTimelineServerTimingTest.appMapper().readValue(r.getContentAsString(), Map.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCancelledRequestEndsWith503RequestCancelled(boolean serverTiming) throws Exception {
        MockMvc mvc = mvc(serverTiming);
        holdThePool();
        UUID id = UUID.randomUUID();
        CompletableFuture<MockHttpServletResponse> pending = async(mvc, get(DENSITY).param("requestId", id.toString()));
        await().atMost(Duration.ofSeconds(5)).until(() -> requests.size() == 1 && executor.queuedQueries() == 1);

        assertThat(mvc.perform(post("/timeline/requests/" + id + "/cancel")).andReturn().getResponse().getStatus()).isEqualTo(204);

        MockHttpServletResponse r = pending.get(5, TimeUnit.SECONDS);
        assertThat(r.getStatus()).isEqualTo(503);
        assertThat(body(r)).containsEntry("errorCode", "ERR_REQUEST_CANCELLED").containsEntry("status", 503);
        assertThat(cancelled("density")).isEqualTo(1.0);
        assertThat(requests.size()).isZero();
        assertThat(executor.activeQueries()).isEqualTo(1);   // only the blocker ever ran
    }

    @Test
    void lateCancelIsANoOp() throws Exception {
        MockMvc mvc = mvc(false);
        UUID id = UUID.randomUUID();
        MockHttpServletResponse done = mvc.perform(get(DENSITY).param("requestId", id.toString())).andReturn().getResponse();
        assertThat(done.getStatus()).isEqualTo(200);
        assertThat(requests.size()).isZero();

        assertThat(mvc.perform(post("/timeline/requests/" + id + "/cancel")).andReturn().getResponse().getStatus()).isEqualTo(204);
        assertThat(cancelled("density")).isZero();
        assertThat(requests.size()).isZero();
        // the id is free again and the next request is not affected
        assertThat(mvc.perform(get(DENSITY).param("requestId", id.toString())).andReturn().getResponse().getStatus()).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"not-a-uuid", "1-1-1-1-1", "123e4567-e89b-12d3-a456-42661417400"})
    void aMalformedRequestIdIs400(String value) throws Exception {
        MockHttpServletResponse r = mvc(false).perform(get(DENSITY).param("requestId", value)).andReturn().getResponse();
        assertThat(r.getStatus()).isEqualTo(400);
        assertThat(r.getContentAsString()).contains("\"field\":\"requestId\"");
        assertThat(requests.size()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"not-a-uuid", "1-1-1-1-1", "123e4567-e89b-12d3-a456-426614174000"})
    void cancelOfAMalformedOrUnknownIdIs204(String id) throws Exception {
        assertThat(mvc(false).perform(post("/timeline/requests/" + id + "/cancel")).andReturn().getResponse().getStatus()).isEqualTo(204);
    }

    @Test
    void withoutARequestIdNothingIsRegistered() throws Exception {
        MockMvc mvc = mvc(false);
        holdThePool();
        CompletableFuture<MockHttpServletResponse> pending = async(mvc, get(DENSITY));
        await().atMost(Duration.ofSeconds(5)).until(() -> executor.queuedQueries() == 1);
        assertThat(requests.size()).isZero();

        blockerToken.cancel();
        assertThat(pending.get(10, TimeUnit.SECONDS).getStatus()).isEqualTo(200);
        assertThat(cancelled("density")).isZero();
    }

    @Test
    void aDuplicateLiveIdIs409AndLeavesTheFirstRunning() throws Exception {
        MockMvc mvc = mvc(false);
        holdThePool();
        UUID id = UUID.randomUUID();
        CompletableFuture<MockHttpServletResponse> first = async(mvc, get(DENSITY).param("requestId", id.toString()));
        await().atMost(Duration.ofSeconds(5)).until(() -> requests.size() == 1 && executor.queuedQueries() == 1);

        MockHttpServletResponse dup = mvc.perform(get(DENSITY).param("requestId", id.toString())).andReturn().getResponse();
        assertThat(dup.getStatus()).isEqualTo(409);
        assertThat(requests.size()).isEqualTo(1);

        blockerToken.cancel();
        assertThat(first.get(10, TimeUnit.SECONDS).getStatus()).isEqualTo(200);
    }

    static String[] endpoints() { return StreamTimelineServerTimingTest.ENDPOINTS; }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("endpoints")
    void everyCancellableReadTakesTheRequestId(String url) throws Exception {
        MockMvc mvc = mvc(false);
        assertThat(mvc.perform(get(url + "&requestId=" + UUID.randomUUID())).andReturn().getResponse().getStatus()).isEqualTo(200);
        MockHttpServletResponse bad = mvc.perform(get(url + "&requestId=nope")).andReturn().getResponse();
        assertThat(bad.getStatus()).isEqualTo(400);
        assertThat(bad.getContentAsString()).contains("\"field\":\"requestId\"");
        assertThat(requests.size()).isZero();
    }
}
