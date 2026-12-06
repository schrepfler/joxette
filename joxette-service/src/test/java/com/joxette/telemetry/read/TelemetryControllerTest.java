package com.joxette.telemetry.read;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class TelemetryControllerTest {

    static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");

    @Mock TelemetryQueryService queries;
    @Mock TelemetryLiveHub hub;
    MockMvc mvc;
    final BackgroundTaskRegistry registry = new BackgroundTaskRegistry();

    @AfterEach
    void stopWriters() {
        registry.stop();
    }

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new TelemetryController(queries, hub, JsonMapper.builder().build(), registry))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
        when(hub.subscribe(any(), any())).thenReturn(() -> { });
    }

    @Test
    void seriesReturnsTheAlignedSeries() throws Exception {
        MetricSeriesQuery q = MetricSeriesQuery.of("joxette.messages.written", "topic=orders",
                T0, T0.plusSeconds(20), 10L);
        when(queries.series(q)).thenReturn(new MetricSeries(q.name(), q.tags(), MetricKind.COUNTER, null, 10,
                q.from(), q.to(), List.of(new SeriesBucket(T0, 1.5, null, null),
                new SeriesBucket(T0.plusSeconds(10), null, null, null))));

        mvc.perform(get("/telemetry/metrics/series")
                        .param("name", "joxette.messages.written").param("tags", "topic=orders")
                        .param("from", "2026-12-05T10:00:00Z").param("to", "2026-12-05T10:00:20Z").param("step", "10"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.kind").value("COUNTER"))
           .andExpect(jsonPath("$.stepSeconds").value(10))
           .andExpect(jsonPath("$.tags.topic").value("orders"))
           .andExpect(jsonPath("$.buckets[0].t").value("2026-12-05T10:00:00Z"))
           .andExpect(jsonPath("$.buckets[0].value").value(1.5))
           .andExpect(jsonPath("$.buckets.length()").value(2));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "joxette.x | NULL         | 2026-12-05T10:00:00Z | 2026-12-05T10:01:00Z | 5",
            "NULL      | NULL         | 2026-12-05T10:00:00Z | 2026-12-05T10:01:00Z | 10",
            "joxette.x | NULL         | 2026-12-05T10:01:00Z | 2026-12-05T10:00:00Z | 10",
            "joxette.x | NULL         | 2026-12-01T00:00:00Z | 2026-12-05T00:00:00Z | 10",
            "joxette.x | topic        | 2026-12-05T10:00:00Z | 2026-12-05T10:01:00Z | 10"
    })
    void invalidSeriesRequestsAre400(String name, String tags, String from, String to, String step) throws Exception {
        var req = get("/telemetry/metrics/series").param("from", from).param("to", to).param("step", step);
        if (name != null) req.param("name", name);
        if (tags != null) req.param("tags", tags);

        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
    }

    @Test
    void telemetryOutageIs503() throws Exception {
        when(queries.flow(any(), any())).thenThrow(UpstreamUnavailableException.telemetry("connection refused", null));

        mvc.perform(get("/telemetry/flow").param("from", "2026-12-05T10:00:00Z").param("to", "2026-12-05T10:01:00Z"))
           .andExpect(status().isServiceUnavailable())
           .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"))
           .andExpect(jsonPath("$.detail").value("Telemetry unavailable: connection refused"));
    }

    @ParameterizedTest
    @CsvSource({
            "/telemetry/flow,   2026-12-06T10:00:00Z, 200",
            "/telemetry/flow,   2026-12-06T10:00:01Z, 400",
            "/telemetry/traces, 2026-12-12T10:00:00Z, 200",
            "/telemetry/traces, 2026-12-12T10:00:01Z, 400"})
    void flowAndTraceWindowsAreCapped(String path, String to, int expected) throws Exception {
        // flow is capped at 24 h and traces at 7 days, counted from 2026-12-05T10:00:00Z
        mvc.perform(get(path).param("from", "2026-12-05T10:00:00Z").param("to", to))
           .andExpect(status().is(expected));
    }

    @Test
    void traceValidatesTheIdAndMapsNotFound() throws Exception {
        mvc.perform(get("/telemetry/traces/not-a-trace"))
           .andExpect(status().isBadRequest());

        String id = "0af7651916cd43dd8448eb211c80319c";
        when(queries.trace(id)).thenThrow(ResourceNotFoundException.trace(id));
        mvc.perform(get("/telemetry/traces/" + id))
           .andExpect(status().isNotFound())
           .andExpect(jsonPath("$.errorCode").value("ERR_NOT_FOUND"));
    }

    @Test
    void traceListDefaultsTheLimit() throws Exception {
        when(queries.traces(T0, T0.plusSeconds(60), "joxette.compaction", 100)).thenReturn(List.of(
                new TraceSummary("0af7651916cd43dd8448eb211c80319c", "joxette.compaction", "h:1", "OK", T0, 5_000, 42L)));

        mvc.perform(get("/telemetry/traces").param("from", "2026-12-05T10:00:00Z")
                        .param("to", "2026-12-05T10:01:00Z").param("name", "joxette.compaction"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$[0].runId").value(42));
    }

    @Test
    void seriesPassesAggAndRejectsAnInvalidOne() throws Exception {
        MetricSeriesQuery q = MetricSeriesQuery.of("joxette.consumer.lag", null, T0, T0.plusSeconds(20), 10L, "sum");
        when(queries.series(q)).thenReturn(new MetricSeries(q.name(), q.tags(), MetricKind.GAUGE, null, 10,
                q.from(), q.to(), List.of(new SeriesBucket(T0, 30.0, 25.0, 35.0))));

        mvc.perform(get("/telemetry/metrics/series").param("name", "joxette.consumer.lag").param("agg", "sum")
                        .param("from", "2026-12-05T10:00:00Z").param("to", "2026-12-05T10:00:20Z").param("step", "10"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.buckets[0].value").value(30.0));

        mvc.perform(get("/telemetry/metrics/series").param("name", "joxette.consumer.lag").param("agg", "median")
                        .param("from", "2026-12-05T10:00:00Z").param("to", "2026-12-05T10:00:20Z").param("step", "10"))
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
    }

    @Test
    void metricsStreamSubscribesAFourPartKeyWithItsAgg() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream").param("series", "joxette.consumer.lag||10|sum"))
           .andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(new LiveKey.Series("joxette.consumer.lag", Map.of(), 10, MetricSeriesQuery.SeriesAgg.SUM)), any());
    }

    @Test
    void metricsStreamSubscribesOneHubKeyPerSeriesValue() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream")
                        .param("series", "joxette.messages.written|topic=orders|10", "joxette.consumer.lag||30"))
           .andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(new LiveKey.Series("joxette.messages.written", Map.of("topic", "orders"), 10)), any());
        verify(hub).subscribe(eq(new LiveKey.Series("joxette.consumer.lag", Map.of(), 30)), any());
    }

    @Test
    void aSingleSeriesValueWithCommasIsNotSplit() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream").param("series", "joxette.write|instance=h:1,topic=orders|60"))
           .andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(new LiveKey.Series("joxette.write", Map.of("instance", "h:1", "topic", "orders"), 60)), any());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 33})
    void metricsStreamNeedsOneToThirtyTwoSeries(int count) throws Exception {
        var req = get("/telemetry/metrics/stream");
        if (count > 0) req.param("series", IntStream.range(0, count).mapToObj(i -> "m" + i + "||10").toArray(String[]::new));

        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
        verify(hub, never()).subscribe(any(), any());
    }

    @Test
    void metricsStreamValidatesEveryKeyBeforeSubscribing() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream").param("series", "joxette.ok||10", "joxette.x||5"))
           .andExpect(status().isBadRequest());
        verify(hub, never()).subscribe(any(), any());
    }

    @Test
    void flowStreamSubscribesTheFlowKey() throws Exception {
        mvc.perform(get("/telemetry/flow/stream")).andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(LiveKey.FLOW), any());
    }
}
