package com.joxette.replay;

import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.KafkaTopicAdmin;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.sink.kafka.KafkaRecordSinkFactory;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.replay.transform.TransformPresetRepository;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.joxette.timeline.TimelineRequests;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Page mode of {@code POST /cassettes/entities/{type}/sol-examples}: {@code paged}, {@code cursor}, {@code nextCursor}. */
@ExtendWith(CursorSigningKeyTestExtension.class)
class CassetteControllerSolExamplesPageTest {

    static final Instant FROM = Instant.parse("2026-01-01T00:00:00Z");
    static final Instant TO = Instant.parse("2026-02-01T00:00:00Z");

    final ObjectMapper mapper = new ObjectMapper();
    MockMvc mvc;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        StreamSequenceLoader loader = mock(StreamSequenceLoader.class);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 150; i++) ids.add("e%04d".formatted(i));
        when(loader.countEntities(eq("order"), any())).thenReturn(150L);
        when(loader.loadPage(eq("order"), any(), any(), nullable(String.class), anyInt())).thenAnswer(inv -> {
            String after = inv.getArgument(3);
            int size = inv.getArgument(4);
            List<String> rest = ids.stream().filter(id -> after == null || id.compareTo(after) > 0).toList();
            boolean more = rest.size() > size;
            List<String> page = more ? rest.subList(0, size) : rest;
            return new SequencePage(page.stream().map(CassetteControllerSolExamplesPageTest::loaded).toList(),
                    page.isEmpty() ? null : page.getLast(), more);
        });
        when(loader.loadEntities(eq("order"), anyList(), any(), any())).thenAnswer(inv ->
                ((List<String>) inv.getArgument(1)).stream().map(CassetteControllerSolExamplesPageTest::loaded)
                        .toList());
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of());
        SolMatchService solMatchService = new SolMatchService(mock(EntityReplayService.class), loader, indexFields,
                new SequencePageCache(64L << 20, Ticker.systemTicker()));

        CassetteController controller = new CassetteController(
                mock(TopicReplayService.class), mock(EntityReplayService.class), mock(SseReplayHandler.class),
                mock(CassetteLifecycleService.class), mock(KafkaRecordSinkFactory.class),
                mock(ScheduledReplayService.class), mock(ReplayMetadataInjector.class),
                mock(TransformPresetRepository.class), new JoxetteProperties(), mapper,
                mock(SequenceMatchService.class), solMatchService, null, mock(FieldSuggestionsService.class),
                mock(CassetteRecordingBus.class), mock(KafkaTopicAdmin.class), mock(ConfigRepository.class),
                (ActorRef<ReplayCoordinatorActor.Cmd>) mock(ActorRef.class), (ActorSystem<Void>) mock(ActorSystem.class),
                Executors.newVirtualThreadPerTaskExecutor(), new StateFoldService(mapper), new DiffService(mapper),
                new TimelineService(), new PortraitService(), mock(SolIndexFields.class));
        controller.setTimelineRequests(new TimelineRequests());
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    private static LoadedSequence loaded(String id) {
        List<EntityRecord> records = List.of(
                new EntityRecord(id, "home", "t", 0, 0, FROM, FROM, null, null, List.of()),
                new EntityRecord(id, "search", "t", 0, 1, FROM.plusSeconds(1), FROM.plusSeconds(1), null, null,
                        List.of()));
        return new LoadedSequence(id, records, List.of(Map.of(), Map.of()));
    }

    private MockHttpServletResponse post(String body) throws Exception {
        return mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                        .post("/cassettes/entities/order/sol-examples")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andReturn().getResponse();
    }

    private String body(String cursor) {
        return "{\"query\":\"match home >> search\",\"from\":\"" + FROM + "\",\"to\":\"" + TO
                + "\",\"paged\":true" + (cursor == null ? "" : ",\"cursor\":\"" + cursor + "\"") + "}";
    }

    @Test
    void pagesChainThroughTheirCursors() throws Exception {
        JsonNode first = mapper.readTree(post(body(null)).getContentAsString());
        assertThat(first.get("examples").size()).isEqualTo(100);
        assertThat(first.get("pagesScanned").asInt()).isEqualTo(1);
        assertThat(first.get("totalSequences").asInt()).isEqualTo(100);
        String cursor = first.get("nextCursor").asString();
        assertThat(cursor).isNotBlank();

        JsonNode second = mapper.readTree(post(body(cursor)).getContentAsString());
        assertThat(second.get("examples").size()).isEqualTo(50);
        assertThat(second.get("examples").get(0).get("entityId").asString()).isEqualTo("e0100");
        assertThat(second.get("totalSequences").asInt()).isEqualTo(150);
        assertThat(second.has("nextCursor")).isFalse();   // omitted after the last page, as in count mode
        assertThat(second.get("pagesScanned").asInt()).isEqualTo(1);
    }

    static Stream<String> foreignCursors() {
        return Stream.of(
                new PreviewCursor("e0099", PreviewCursor.fingerprint("order", FROM, TO.plusSeconds(1), null)).encode(),
                new PreviewCursor("e0099", PreviewCursor.fingerprint("payment", FROM, TO, null)).encode(),
                "sp1|tampered",
                new TopicCursor(FROM, 0, 1L).encode());
    }

    @ParameterizedTest
    @MethodSource("foreignCursors")
    void aCursorOfAnotherQueryIs400InvalidCursor(String cursor) throws Exception {
        MockHttpServletResponse r = post(body(cursor));
        assertThat(r.getStatus()).isEqualTo(400);
        assertThat(r.getContentAsString()).contains("\"errorCode\":\"ERR_INVALID_CURSOR\"");
    }

    @Test
    void countModeHasNoCursorFields() throws Exception {
        MockHttpServletResponse r = post("{\"query\":\"match home >> search\",\"maxSequences\":120}");
        assertThat(r.getStatus()).isEqualTo(200);
        JsonNode json = mapper.readTree(r.getContentAsString());
        assertThat(json.get("totalSequences").asInt()).isEqualTo(120);
        assertThat(json.get("examples").size()).isEqualTo(25);
        assertThat(json.has("nextCursor")).isFalse();
        assertThat(json.has("pagesScanned")).isFalse();
    }
}
