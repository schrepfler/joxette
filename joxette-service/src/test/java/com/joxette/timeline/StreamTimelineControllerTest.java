package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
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
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class StreamTimelineControllerTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");

    @Mock StreamService service;
    @Mock StreamFollowService follow;
    final BackgroundTaskRegistry registry = new BackgroundTaskRegistry();
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        registry.start();
        mvc = MockMvcBuilders.standaloneSetup(new StreamTimelineController(service, follow, registry))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @AfterEach
    void tearDown() {
        registry.stop();
    }

    @Test
    void matchersReturnsTheLabelsWithExplicitNulls_andNeedsTopicsAndType() throws Exception {
        when(service.matchers(new StreamSource.Topics(List.of("feed")), "order")).thenReturn(new MatchersResponse("order",
                List.of(new MatcherLabel(6, null, 0, "#1"), new MatcherLabel(5, "orderCreated", 1, "orderCreated"))));

        mvc.perform(get("/timeline/matchers").param("topics", "feed").param("type", "order"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.type").value("order"))
           .andExpect(jsonPath("$.matchers[0].id").value(6))
           .andExpect(jsonPath("$.matchers[0].name").value(org.hamcrest.Matchers.nullValue()))
           .andExpect(jsonPath("$.matchers[0].label").value("#1"))
           .andExpect(jsonPath("$.matchers[1].ordinal").value(1));
        mvc.perform(get("/timeline/matchers").param("type", "order")).andExpect(status().isBadRequest());
    }

    @Test
    void recordReturnsValueAndHeadersAnd404WhenMissing() throws Exception {
        when(service.record(any(), eq("orders"), eq(1), eq(7L), eq(T0)))
                .thenReturn(new StreamRecord("e30", List.of(new com.joxette.replay.CassetteRecord.Header("h", "v"))));
        when(service.record(any(), eq("orders"), eq(1), eq(8L), any()))
                .thenThrow(new ResourceNotFoundException("No record"));
        mvc.perform(get("/timeline/record").param("topics", "orders").param("topic", "orders").param("partition", "1")
                        .param("offset", "7").param("at", "2026-12-06T10:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.value").value("e30"))
           .andExpect(jsonPath("$.headers[0].key").value("h"));
        mvc.perform(get("/timeline/record").param("topics", "orders").param("topic", "orders").param("partition", "1")
                        .param("offset", "8").param("at", "2026-12-06T10:00:00Z"))
           .andExpect(status().isNotFound());
    }

    @Test
    void densityReturnsTheContractShape() throws Exception {
        when(service.density(any(), eq(60L))).thenReturn(new DensityResponse(T0, T0.plusSeconds(3600), 60, "topic", null,
                List.of(new DensityLane("orders", 3, false, List.of(new DensityBucket(T0.toEpochMilli(), 3, Map.of()))),
                        new DensityLane("ghost", 0, true, List.of())),
                null));

        mvc.perform(get("/timeline/density").param("topics", "orders,payments").param("lanesBy", "topic")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z").param("step", "60")
                        .param("filter", "hide:json:$.note:a,b").param("pinned", "ghost").param("pinned", "x,y"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.from").value("2026-12-06T10:00:00Z"))
           .andExpect(jsonPath("$.stepSeconds").value(60))
           .andExpect(jsonPath("$.colourBy").value(nullValue()))
           .andExpect(jsonPath("$.other").value(nullValue()))
           .andExpect(jsonPath("$.lanes[0].lane").value("orders"))
           .andExpect(jsonPath("$.lanes[0].buckets[0].t").value(T0.toEpochMilli()))
           .andExpect(jsonPath("$.lanes[0].buckets[0].byColour").isMap())
           .andExpect(jsonPath("$.lanes[1].pinned").value(true));

        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).density(q.capture(), eq(60L));
        assertThat(q.getValue().filters()).singleElement().satisfies(f -> assertThat(f.value()).isEqualTo("a,b"));
        assertThat(q.getValue().pinned()).containsExactly("ghost", "x,y");
    }

    @Test
    void densityKeepReachesTheQuery() throws Exception {
        when(service.density(any(), eq(60L))).thenReturn(new DensityResponse(T0, T0.plusSeconds(3600), 60, "topic", null,
                List.of(), null));
        mvc.perform(get("/timeline/density").param("topics", "orders").param("lanesBy", "messageType")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z").param("step", "60")
                        .param("pinned", "p").param("keep", "b").param("keep", "a,c"))
           .andExpect(status().isOk());
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).density(q.capture(), eq(60L));
        assertThat(q.getValue().pinned()).containsExactly("p");
        assertThat(q.getValue().keep()).containsExactly("b", "a,c");
    }

    @Test
    void densityRejectsTooManyPinnedAndKeptLanesOnKeep() throws Exception {
        var req = get("/timeline/density").param("topics", "orders")
                .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z").param("step", "60");
        for (int i = 0; i < 30; i++) req.param("pinned", "p" + i);
        for (int i = 0; i < 21; i++) req.param("keep", "k" + i);
        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errors[0].field").value("keep"));
    }

    @Test
    void eventsIgnoreKeepAndPinned() throws Exception {
        when(service.events(any(), anyInt(), any(), any())).thenReturn(new StreamEventPage(List.of(), null, false));
        mvc.perform(get("/timeline/events").param("topics", "orders").param("keep", "x".repeat(600)).param("pinned", "y")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk());
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).events(q.capture(), anyInt(), any(), any());
        assertThat(q.getValue().keep()).isEmpty();
        assertThat(q.getValue().pinned()).isEmpty();
    }

    @Test
    void eventsReturnsAPageWithExplicitNulls() throws Exception {
        when(service.events(any(), eq(2000), eq(null), eq(null))).thenReturn(new StreamEventPage(List.of(
                new StreamEvent("orders", 1, 42, T0, T0.plusMillis(5), "k", null, "1", null, null, "{}")), null, false));

        mvc.perform(get("/timeline/events").param("topics", "orders")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.events[0].offset").value(42))
           .andExpect(jsonPath("$.events[0].timestamp").value("2026-12-06T10:00:00Z"))
           .andExpect(jsonPath("$.events[0].entity").value(nullValue()))
           .andExpect(jsonPath("$.events[0].colour").value(nullValue()))
           .andExpect(jsonPath("$.cursor").value(nullValue()))
           .andExpect(jsonPath("$.hasMore").value(false));
    }

    @Test
    void eventsPassesLimitCursorAndFind() throws Exception {
        when(service.events(any(), anyInt(), any(), any())).thenReturn(new StreamEventPage(List.of(), null, false));
        mvc.perform(get("/timeline/events").param("entity", "order:o-1").param("limit", "50").param("cursor", "abc")
                        .param("find", "json:$.status:PAID")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk());
        verify(service).events(any(), eq(50), eq("abc"), eq(new StreamFind(StreamFind.Kind.JSON, "$.status", "PAID")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "NULL   | NULL    | NULL                | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | order:1 | NULL                | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | offset              | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | json:$.a;DROP TABLE | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | header:a:b          | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | NULL                | 2026-12-06T11:00:00Z | 2026-12-06T10:00:00Z",
    })
    void invalidRequestsAre400Validation(String topics, String entity, String lanesBy, String from, String to) throws Exception {
        var req = get("/timeline/density").param("from", from).param("to", to).param("step", "60");
        if (topics != null) req.param("topics", topics);
        if (entity != null) req.param("entity", entity);
        if (lanesBy != null) req.param("lanesBy", lanesBy);
        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
    }

    @Test
    void notFoundAndUnavailableAreRenderedByTheHandler() throws Exception {
        when(service.density(any(), anyLong())).thenThrow(ResourceNotFoundException.topic("nope"));
        mvc.perform(get("/timeline/density").param("topics", "nope")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z").param("step", "60"))
           .andExpect(status().isNotFound())
           .andExpect(jsonPath("$.errorCode").value("ERR_NOT_FOUND"));

        when(service.events(any(), anyInt(), any(), any()))
                .thenThrow(UpstreamUnavailableException.database("stream query timed out after 10000 ms", null));
        mvc.perform(get("/timeline/events").param("topics", "orders")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isServiceUnavailable())
           .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"));
    }

    @Test
    void followStartsAnSseStream() throws Exception {
        when(follow.open(any(), any())).thenReturn(new StreamFollowSession(new StreamFollowSession.Sink() {
            @Override public void event(String name, String data) { }
            @Override public void comment(String text) { }
            @Override public void close() { }
        }, new tools.jackson.databind.ObjectMapper(), List.of(), List.of(), Map::of, java.time.Duration.ofSeconds(15), registry));
        mvc.perform(get("/timeline/follow").param("topics", "a,b").param("lanesBy", "topic"))
           .andExpect(request().asyncStarted());
    }

    @Test
    void followCapacityIs409() throws Exception {
        when(follow.open(any(), any())).thenThrow(ConflictException.followCapacityReached(64));
        mvc.perform(get("/timeline/follow").param("topics", "a"))
           .andExpect(status().isConflict())
           .andExpect(jsonPath("$.errorCode").value("ERR_CONFLICT"));
    }

    @Test
    void filterValueWithCommaAndColonRoundTripsIntact() throws Exception {
        when(service.events(any(), anyInt(), any(), any())).thenReturn(new StreamEventPage(List.of(), null, false));
        mvc.perform(get("/timeline/events").param("topics", "orders").param("filter", "hide:json:$.note:a,b:c")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk());
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).events(q.capture(), anyInt(), any(), any());
        assertThat(q.getValue().filters()).singleElement().satisfies(f -> assertThat(f.value()).isEqualTo("a,b:c"));
    }

    @Test
    void followValidationFailureIs400ProblemJsonEvenWithEventStreamAccept() throws Exception {
        mvc.perform(get("/timeline/follow").param("topics", "a").param("lanesBy", "bogus")
                        .accept(org.springframework.http.MediaType.TEXT_EVENT_STREAM))
           .andExpect(status().isBadRequest())
           .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content()
                   .contentTypeCompatibleWith(org.springframework.http.MediaType.APPLICATION_PROBLEM_JSON))
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
        org.mockito.Mockito.verifyNoInteractions(follow);
    }

    @Test
    void streamsPathStillRoutesToTheSavedStreamController() throws Exception {
        var sc = org.mockito.Mockito.mock(com.joxette.streams.StreamController.class);
        var m = MockMvcBuilders.standaloneSetup(new StreamTimelineController(service, follow, registry), sc).build();
        m.perform(get("/streams/abc"));
        verify(sc).getStream(eq("abc"));
    }

    @Test
    void fieldsDefaultsTheSampleAndReturnsTheContractShape() throws Exception {
        when(service.fields(any(), eq(2000))).thenReturn(new FieldsResponse(
                List.of(new FieldPath("$.status", 1.0, 2, List.of("PAID", "OPEN"))), List.of("order"), true, 2));
        mvc.perform(get("/timeline/fields").param("topics", "orders")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.paths[0].path").value("$.status"))
           .andExpect(jsonPath("$.paths[0].sampleValues[1]").value("OPEN"))
           .andExpect(jsonPath("$.entityTypes[0]").value("order"))
           .andExpect(jsonPath("$.messageTypes").value(true));
    }

    @Test
    void fieldsPassesAnExplicitSampleThrough() throws Exception {
        when(service.fields(any(), eq(50))).thenReturn(new FieldsResponse(List.of(), List.of(), false, 0));
        mvc.perform(get("/timeline/fields").param("topics", "orders").param("sample", "50")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk());
        verify(service).fields(any(), eq(50));
    }

    @Test
    void valuesParsesTheDimensionAndDefaultsTheLimit() throws Exception {
        when(service.values(any(), eq(new StreamDimension(StreamDimension.Kind.JSON, "$.status")), any(), eq("P"), eq(50), any(), any()))
                .thenReturn(new ValuesResponse(List.of(new ValueCount("PAID", 3))));
        mvc.perform(get("/timeline/values").param("topics", "orders").param("dim", "json:$.status").param("prefix", "P")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.values[0].value").value("PAID"))
           .andExpect(jsonPath("$.values[0].count").value(3));
    }

    @ParameterizedTest
    @CsvSource({"/timeline/density", "/timeline/events", "/timeline/fields", "/timeline/values"})
    void theEntityTypeParamReachesTheServiceAsTheSource(String path) throws Exception {
        when(service.density(any(), anyLong())).thenReturn(new DensityResponse(T0, T0.plusSeconds(3600), 60, "entity:order", null,
                List.of(), null, null));
        when(service.events(any(), anyInt(), any(), any())).thenReturn(new StreamEventPage(List.of(), null, false));
        when(service.fields(any(), anyInt())).thenReturn(new FieldsResponse(List.of(), List.of("order"), false, 0));
        when(service.values(any(), any(), any(), any(), anyInt(), any(), any())).thenReturn(new ValuesResponse(List.of()));
        var request = get(path).param("entityType", "order").param("from", "2026-12-06T10:00:00Z")
                .param("to", "2026-12-06T11:00:00Z").param("step", "60");
        // /values names its dimension `dim`; on /events `dim` is a dim chip (<key>:<value>)
        if (path.equals("/timeline/values")) request.param("dim", "entity:order");
        mvc.perform(request).andExpect(status().isOk());
        StreamSource expected = new StreamSource.EntityType("order");
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        switch (path) {
            case "/timeline/density" -> {
                verify(service).density(q.capture(), eq(60L));
                assertThat(q.getValue().source()).isEqualTo(expected);
                assertThat(q.getValue().lanesBy().wire()).isEqualTo("entity:order");
            }
            case "/timeline/events" -> {
                verify(service).events(q.capture(), anyInt(), any(), any());
                assertThat(q.getValue().source()).isEqualTo(expected);
            }
            case "/timeline/fields" -> {
                verify(service).fields(q.capture(), anyInt());
                assertThat(q.getValue().source()).isEqualTo(expected);
            }
            default -> verify(service).values(eq(expected), any(), any(), any(), anyInt(), any(), any());
        }
    }

    @Test
    void recordAndFollowAcceptTheEntityTypeSource() throws Exception {
        when(service.record(any(), any(), anyInt(), anyLong(), any())).thenReturn(new StreamRecord("e30", List.of()));
        mvc.perform(get("/timeline/record").param("entityType", "order").param("topic", "orders.only").param("partition", "1")
                        .param("offset", "7").param("at", "2026-12-06T10:00:00Z"))
           .andExpect(status().isOk());
        verify(service).record(eq(new StreamSource.EntityType("order")), eq("orders.only"), eq(1), eq(7L), eq(T0));

        when(follow.open(any(), any())).thenThrow(new ConflictException("full"));
        mvc.perform(get("/timeline/follow").param("entityType", "order")).andExpect(status().isConflict());
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(follow).open(q.capture(), any());
        assertThat(q.getValue().source()).isEqualTo(new StreamSource.EntityType("order"));
    }

    @Test
    void rangeReturnsTheRecordedSpanWithExplicitNulls() throws Exception {
        when(service.range(eq(new StreamSource.Entity("order", "o-1"))))
                .thenReturn(new StreamRange(T0, T0.plusSeconds(90)));
        when(service.range(eq(new StreamSource.EntityType("order")))).thenReturn(new StreamRange(null, null));
        when(service.range(eq(new StreamSource.Topics(List.of("nope"))))).thenThrow(ResourceNotFoundException.topic("nope"));
        when(service.range(eq(new StreamSource.Topics(List.of("slow")))))
                .thenThrow(UpstreamUnavailableException.database("stream query timed out after 10000 ms", null));

        mvc.perform(get("/timeline/range").param("entity", "order:o-1"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.from").value("2026-12-06T10:00:00Z"))
           .andExpect(jsonPath("$.to").value("2026-12-06T10:01:30Z"));
        mvc.perform(get("/timeline/range").param("entityType", "order"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.from").value(nullValue()))
           .andExpect(jsonPath("$.to").value(nullValue()));
        mvc.perform(get("/timeline/range").param("topics", "nope")).andExpect(status().isNotFound());
        mvc.perform(get("/timeline/range").param("topics", "slow")).andExpect(status().isServiceUnavailable());
    }

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "NULL,   NULL,      NULL",
            "orders, order:o-1, NULL",
            "NULL,   order,     NULL",
            "NULL,   NULL,      Bad-Type",
    })
    void rangeRejectsAnythingButExactlyOneValidSource(String topics, String entity, String entityType) throws Exception {
        var req = get("/timeline/range");
        if (topics != null) req.param("topics", topics);
        if (entity != null) req.param("entity", entity);
        if (entityType != null) req.param("entityType", entityType);
        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
    }

    @Test
    void headerKeysDefaultsTheLimitPassesTheSearchAndReturnsTheContractShape() throws Exception {
        when(service.headerKeys(any(), eq("stat"), eq(20))).thenReturn(new HeaderKeysResponse(
                List.of(new HeaderKey("status-code", 0.98, 3, List.of("200", "404"))), 2000));
        mvc.perform(get("/timeline/header-keys").param("topics", "orders").param("q", "stat")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.keys[0].key").value("status-code"))
           .andExpect(jsonPath("$.keys[0].present").value(0.98))
           .andExpect(jsonPath("$.keys[0].distinct").value(3))
           .andExpect(jsonPath("$.keys[0].sampleValues[1]").value("404"))
           .andExpect(jsonPath("$.sampled").value(2000));
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).headerKeys(q.capture(), eq("stat"), eq(20));
        assertThat(q.getValue().source()).isEqualTo(new StreamSource.Topics(List.of("orders")));
        assertThat(q.getValue().from()).isEqualTo(T0);
        assertThat(q.getValue().to()).isEqualTo(T0.plusSeconds(3600));
    }

    @Test
    void headerKeysPassesAnExplicitLimitTheEntityTypeSourceAndTheServicesErrors() throws Exception {
        // A search reads every row of the window: more than an int can count.
        when(service.headerKeys(any(), org.mockito.ArgumentMatchers.isNull(), eq(50)))
                .thenReturn(new HeaderKeysResponse(List.of(), 3_000_000_000L));
        mvc.perform(get("/timeline/header-keys").param("entityType", "order").param("limit", "50")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.keys").isEmpty())
           .andExpect(jsonPath("$.sampled").value(3_000_000_000L));
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).headerKeys(q.capture(), org.mockito.ArgumentMatchers.isNull(), eq(50));
        assertThat(q.getValue().source()).isEqualTo(new StreamSource.EntityType("order"));

        when(service.headerKeys(any(), eq("x"), anyInt()))
                .thenThrow(com.joxette.api.error.ValidationException.field("q", "longer than 128 characters"));
        mvc.perform(get("/timeline/header-keys").param("topics", "orders").param("q", "x")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
        when(service.headerKeys(any(), eq("slow"), anyInt()))
                .thenThrow(UpstreamUnavailableException.database("stream query timed out after 10000 ms", null));
        mvc.perform(get("/timeline/header-keys").param("topics", "orders").param("q", "slow")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isServiceUnavailable());
    }

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "NULL,   NULL,      2026-12-06T10:00:00Z, 2026-12-06T11:00:00Z",   // no source
            "orders, order:o-1, 2026-12-06T10:00:00Z, 2026-12-06T11:00:00Z",   // two sources
            "orders, NULL,      2026-12-06T11:00:00Z, 2026-12-06T10:00:00Z",   // from after to
            "orders, NULL,      NULL,                 2026-12-06T11:00:00Z",   // no from
    })
    void headerKeysRejectsABadSourceOrWindow(String topics, String entity, String from, String to) throws Exception {
        var req = get("/timeline/header-keys");
        if (topics != null) req.param("topics", topics);
        if (entity != null) req.param("entity", entity);
        if (from != null) req.param("from", from);
        if (to != null) req.param("to", to);
        mvc.perform(req).andExpect(status().isBadRequest());
        verify(service, org.mockito.Mockito.never()).headerKeys(any(), any(), anyInt());
    }

    // ------------------------------------------------------------------ dim chips

    @Test
    void eventsPassDimChipsAndCarryDimmedOnlyWhenJudged() throws Exception {
        when(service.events(any(), anyInt(), any(), any())).thenReturn(new StreamEventPage(List.of(
                new StreamEvent("orders", 1, 42, T0, T0.plusMillis(5), "k", null, "1", null, null, "{}", true),
                new StreamEvent("orders", 1, 43, T0, T0.plusMillis(5), "k", null, "1", null, null, "{}")), null, false));
        mvc.perform(get("/timeline/events").param("topics", "orders").param("filter", "hide:topic:x")
                        .param("dim", "json:$.deep.code:a,b:c").param("dim", "header:region:eu")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.events[0].dimmed").value(true))
           .andExpect(jsonPath("$.events[1].dimmed").doesNotExist());
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).events(q.capture(), anyInt(), any(), any());
        assertThat(q.getValue().dims()).extracting(StreamFilter::key, StreamFilter::value).containsExactly(
                org.assertj.core.api.Assertions.tuple(new StreamDimension(StreamDimension.Kind.JSON, "$.deep.code"), "a,b:c"),
                org.assertj.core.api.Assertions.tuple(new StreamDimension(StreamDimension.Kind.HEADER, "region"), "eu"));
        assertThat(q.getValue().filters()).extracting(StreamFilter::mode).containsExactly(StreamFilter.Mode.HIDE);
    }

    @Test
    void followPassesDimChips() throws Exception {
        when(follow.open(any(), any())).thenReturn(new StreamFollowSession(new StreamFollowSession.Sink() {
            @Override public void event(String name, String data) { }
            @Override public void comment(String text) { }
            @Override public void close() { }
        }, new tools.jackson.databind.ObjectMapper(), List.of(), List.of(), Map::of, java.time.Duration.ofSeconds(15), registry));
        mvc.perform(get("/timeline/follow").param("topics", "a").param("dim", "messageType:Paid"))
           .andExpect(request().asyncStarted());
        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(follow).open(q.capture(), any());
        assertThat(q.getValue().dims()).extracting(StreamFilter::value).containsExactly("Paid");
    }

    @Test
    void aBadDimChipIs400() throws Exception {
        mvc.perform(get("/timeline/events").param("topics", "orders").param("dim", "bogus:x")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("dim")));
    }
}
