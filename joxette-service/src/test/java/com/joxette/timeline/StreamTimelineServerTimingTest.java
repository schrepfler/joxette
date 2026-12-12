package com.joxette.timeline;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

@ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamTimelineServerTimingTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    static final String WINDOW = "&from=2026-12-06T10:00:00Z&to=2026-12-06T11:00:00Z";
    static final Pattern HEADER = Pattern.compile(
            "wait;dur=(\\d+\\.\\d), query;dur=(\\d+\\.\\d), build;dur=(\\d+\\.\\d), serialize;dur=(\\d+\\.\\d)");

    Connection shared;
    DuckDBConnection executorBase;
    StreamQueryExecutor executor;
    StreamQueryExecutor slowExecutor;
    BackgroundTaskRegistry registry = new BackgroundTaskRegistry();
    MockMvc off;
    MockMvc on;
    MockMvc onTimingOut;
    MockMvc offTimingOut;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = (DuckDBConnection) ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 8);
        slowExecutor = new StreamQueryExecutor(executorBase, Duration.ofMillis(1), 8);
        DuckDBTestSupport.createGeneralCassetteTable(shared, "orders.events");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.events', 'general', false)");
        }
        for (int i = 0; i < 300; i++) {
            DuckDBTestSupport.insertCassetteRow(shared, "orders.events", i % 3, i, T0.plusSeconds(i), T0.plusSeconds(i),
                    "k" + i, ("{\"n\":" + i + "}").getBytes(StandardCharsets.UTF_8), i % 2 == 0 ? "Created" : "Paid");
        }
        registry.start();
        JoxetteProperties flagOff = new JoxetteProperties();
        JoxetteProperties flagOn = new JoxetteProperties();
        flagOn.getTimeline().setServerTiming(true);
        JsonMapper json = appMapper();
        off = mvc(service(executor), flagOff, json);
        on = mvc(service(executor), flagOn, json);
        onTimingOut = mvc(service(slowExecutor), flagOn, json);
        offTimingOut = mvc(service(slowExecutor), flagOff, json);
    }

    @AfterEach
    void tearDown() throws Exception {
        registry.stop();
        executor.close();
        slowExecutor.close();
        executorBase.close();
        shared.close();
    }

    /** The application's mapper configuration: Boot's ProblemDetail mixin plus OpenApiConfig's customizer. */
    static JsonMapper appMapper() {
        JsonMapper.Builder b = JsonMapper.builder().addMixIn(org.springframework.http.ProblemDetail.class,
                org.springframework.http.converter.json.ProblemDetailJacksonMixin.class);
        new com.joxette.config.OpenApiConfig().joxetteJsonMapperBuilderCustomizer().customize(b);
        return b.build();
    }

    private static StreamService service(StreamQueryExecutor ex) {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of());
        StreamSql sql = new StreamSql();
        return new StreamService(new StreamCatalog(ex, sql), ex, sql, new EntityAttributor(router));
    }

    private MockMvc mvc(StreamService service, JoxetteProperties props, JsonMapper json) {
        return MockMvcBuilders.standaloneSetup(
                        new StreamTimelineController(service, mock(StreamFollowService.class), registry, props, json))
                .setMessageConverters(new org.springframework.http.converter.ByteArrayHttpMessageConverter(),
                        new org.springframework.http.converter.json.JacksonJsonHttpMessageConverter(json))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    static String[] endpoints() { return ENDPOINTS; }

    static final String[] ENDPOINTS = {
            "/timeline/density?topics=orders.events&lanesBy=topic&step=60" + WINDOW,
            "/timeline/events?topics=orders.events&limit=50" + WINDOW,
            "/timeline/values?topics=orders.events&dim=partition" + WINDOW,
            "/timeline/range?topics=orders.events",
            "/timeline/fields?topics=orders.events" + WINDOW,
            "/timeline/header-keys?topics=orders.events" + WINDOW};

    @ParameterizedTest
    @MethodSource("endpoints")
    void flagOffHasNoHeaderAndTheSameBodyAsFlagOn(String url) throws Exception {
        MockHttpServletResponse r = off.perform(get(url)).andReturn().getResponse();
        MockHttpServletResponse timed = on.perform(get(url)).andReturn().getResponse();
        assertThat(r.getStatus()).isEqualTo(200);
        assertThat(r.getHeader("Server-Timing")).isNull();
        assertThat(r.getContentAsByteArray()).isNotEmpty().isEqualTo(timed.getContentAsByteArray());
    }

    @ParameterizedTest
    @MethodSource("endpoints")
    void flagOnAddsTheHeaderAndKeepsTheBodyIdentical(String url) throws Exception {
        MockHttpServletResponse base = off.perform(get(url)).andReturn().getResponse();
        MockHttpServletResponse timed = on.perform(get(url)).andReturn().getResponse();

        assertThat(timed.getStatus()).isEqualTo(200);
        assertThat(timed.getContentType()).startsWith("application/json");
        Matcher m = HEADER.matcher(timed.getHeader("Server-Timing"));
        assertThat(m.matches()).as(timed.getHeader("Server-Timing")).isTrue();
        for (int i = 1; i <= 4; i++) assertThat(Double.parseDouble(m.group(i))).isGreaterThanOrEqualTo(0);
        assertThat(timed.getContentAsByteArray()).isEqualTo(base.getContentAsByteArray());
    }

    @Test
    void queriesAreCountedInTheHeader() throws Exception {
        String h = on.perform(get(ENDPOINTS[0])).andReturn().getResponse().getHeader("Server-Timing");
        Matcher m = HEADER.matcher(h);
        assertThat(m.matches()).isTrue();
        assertThat(Double.parseDouble(m.group(2))).as("query").isGreaterThan(0);
    }

    @ParameterizedTest
    @MethodSource("endpoints")
    void anAcceptThatExcludesJsonGetsTheSameStatusWithTheFlagOnAndOff(String url) throws Exception {
        int expected = off.perform(get(url).accept("text/plain")).andReturn().getResponse().getStatus();
        assertThat(expected).isEqualTo(406);
        assertThat(on.perform(get(url).accept("text/plain")).andReturn().getResponse().getStatus()).isEqualTo(406);
    }

    @Test
    void errorsKeepTheirBody() throws Exception {
        String badStep = "/timeline/density?topics=orders.events&lanesBy=topic&step=0" + WINDOW;
        String ok = "/timeline/density?topics=orders.events&lanesBy=topic&step=60" + WINDOW;

        MockHttpServletResponse off400 = off.perform(get(badStep)).andReturn().getResponse();
        MockHttpServletResponse on400 = on.perform(get(badStep)).andReturn().getResponse();
        assertThat(on400.getStatus()).isEqualTo(400);
        assertThat(on400.getContentType()).contains("problem+json");
        assertThat(problem(on400)).isEqualTo(problem(off400)).containsKey("errorCode");

        MockHttpServletResponse off503 = offTimingOut.perform(get(ok)).andReturn().getResponse();
        MockHttpServletResponse on503 = onTimingOut.perform(get(ok)).andReturn().getResponse();
        assertThat(on503.getStatus()).isEqualTo(503);
        assertThat(on503.getContentType()).contains("problem+json");
        assertThat(problem(on503)).isEqualTo(problem(off503)).containsKey("errorCode");
    }

    /** The ProblemDetail without its volatile fields (timestamp, traceId, and which of queued/running timed out). */
    @SuppressWarnings("unchecked")
    private static java.util.Map<String, Object> problem(MockHttpServletResponse r) throws Exception {
        java.util.Map<String, Object> m = new java.util.TreeMap<>(appMapper().readValue(r.getContentAsString(), java.util.Map.class));
        m.remove("timestamp");
        m.remove("traceId");
        m.computeIfPresent("detail", (k, v) -> v.toString().replaceAll("\\((queued|running)\\)", "(x)"));
        return m;
    }

    @Test
    void followIsUntouched() throws Exception {
        StreamFollowService follow = mock(StreamFollowService.class);
        when(follow.open(any(), any())).thenReturn(mock(StreamFollowSession.class));
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new StreamTimelineController(service(executor), follow, registry,
                propsOn(), appMapper())).setControllerAdvice(new GlobalExceptionHandler()).build();
        MockHttpServletResponse r = mvc.perform(get("/timeline/follow?topics=orders.events")).andReturn().getResponse();
        assertThat(r.getHeader("Server-Timing")).isNull();
    }

    private static JoxetteProperties propsOn() {
        JoxetteProperties p = new JoxetteProperties();
        p.getTimeline().setServerTiming(true);
        return p;
    }
}
