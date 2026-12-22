package com.joxette.replay;

import tools.jackson.databind.ObjectMapper;
import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.KafkaTopicAdmin;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.sink.kafka.KafkaRecordSinkFactory;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.replay.transform.TransformPresetRepository;
import com.joxette.streams.hints.SolHints;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.format.support.DefaultFormattingConversionService;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class CassetteControllerSolFieldsTest {

    @Mock TopicReplayService        topicService;
    @Mock EntityReplayService       entityService;
    @Mock SseReplayHandler          sseHandler;
    @Mock CassetteLifecycleService  lifecycle;
    @Mock KafkaRecordSinkFactory    sinkFactory;
    @Mock ScheduledReplayService    scheduledReplayService;
    @Mock ReplayMetadataInjector    metadataInjector;
    @Mock TransformPresetRepository presetRepository;
    @Mock SequenceMatchService      sequenceMatchService;
    @Mock FieldSuggestionsService   fieldSuggestionsService;
    @Mock CassetteRecordingBus      recordingBus;
    @Mock KafkaTopicAdmin           kafkaTopicAdmin;
    @Mock ConfigRepository          configRepository;
    @Mock com.joxette.streams.SolIndexFields solIndexFields;
    @Mock com.joxette.streams.hints.SolHintsService solHintsService;
    @SuppressWarnings("unchecked")
    @Mock ActorRef<ReplayCoordinatorActor.Cmd> replayCoordinator;
    @SuppressWarnings("unchecked")
    @Mock ActorSystem<Void>         actorSystem;

    private MockMvc mvc;
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        JoxetteProperties properties = new JoxetteProperties();

        CassetteController controller = new CassetteController(
                topicService, entityService, sseHandler, lifecycle, sinkFactory,
                scheduledReplayService, metadataInjector, presetRepository, properties,
                mapper, sequenceMatchService, null, null,
                fieldSuggestionsService, recordingBus, kafkaTopicAdmin, configRepository,
                replayCoordinator, actorSystem,
                Executors.newVirtualThreadPerTaskExecutor(),
                new StateFoldService(mapper),
                new DiffService(mapper),
                new TimelineService(),
                new PortraitService(), solIndexFields);
        controller.setSolHintsService(solHintsService);

        DefaultFormattingConversionService conversion = new DefaultFormattingConversionService();
        conversion.addConverter(String.class, Order.class, Order::parse);
        conversion.addConverter(String.class, SolOutput.class, SolOutput::parse);
        conversion.addConverter(String.class, ReplayOutputMode.class, ReplayOutputMode::parse);
        conversion.addConverter(String.class, ResponseFormat.class, ResponseFormat::parse);
        conversion.addConverter(String.class, StateFoldStrategy.class, StateFoldStrategy::parse);
        conversion.addConverter(String.class, DedupPolicy.class, DedupPolicy::parse);

        mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .setConversionService(conversion)
                .build();
    }

    private static com.joxette.streams.SolIndexFields.SolIndexField field(String name, String type, String topic) {
        return new com.joxette.streams.SolIndexFields.SolIndexField(name, type, "value", "$." + name.substring(3), List.of(topic));
    }

    @Test
    void solFields_listsIndexFieldsOfTheType() throws Exception {
        when(configRepository.findEntityType("order")).thenReturn(java.util.Optional.of(
                new com.joxette.management.EntityTypeConfig("order", 16, null)));
        when(solIndexFields.describe("order")).thenReturn(List.of(
                field("ix_amount", "double", "orders"), field("ix_region", "string", "payments")));

        mvc.perform(get("/cassettes/entities/order/sol-fields"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.indexFields.length()").value(2))
           .andExpect(jsonPath("$.indexFields[0].name").value("ix_amount"))
           .andExpect(jsonPath("$.indexFields[0].type").value("double"))
           .andExpect(jsonPath("$.indexFields[0].source").value("value"))
           .andExpect(jsonPath("$.indexFields[0].expression").value("$.amount"))
           .andExpect(jsonPath("$.indexFields[0].topics[0]").value("orders"))
           .andExpect(jsonPath("$.indexFields[1].name").value("ix_region"));
    }

    @Test
    void solFields_emptyWhenNoFields() throws Exception {
        when(configRepository.findEntityType("order")).thenReturn(java.util.Optional.of(
                new com.joxette.management.EntityTypeConfig("order", 16, null)));
        when(solIndexFields.describe("order")).thenReturn(List.of());

        mvc.perform(get("/cassettes/entities/order/sol-fields"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.indexFields.length()").value(0));
    }

    @Test
    void solFields_unknownTypeIs404() throws Exception {
        when(configRepository.findEntityType("nope")).thenReturn(java.util.Optional.empty());

        mvc.perform(get("/cassettes/entities/nope/sol-fields"))
           .andExpect(status().isNotFound())
           .andExpect(jsonPath("$.errorCode").value("ERR_NOT_FOUND"));
        verifyNoInteractions(solIndexFields);
    }

    @Test
    void solHints_returnsEachEventsFieldsWithoutNulls() throws Exception {
        java.time.Instant from = java.time.Instant.parse("2026-12-01T00:00:00Z");
        java.time.Instant to = java.time.Instant.parse("2026-12-08T00:00:00Z");
        when(solHintsService.hints("order", from, to)).thenReturn(new SolHints(200, List.of(
                new SolHints.EventHints("checkout", 200, List.of(
                        new SolHints.FieldHint("plan", "text", false, 1.0, 2,
                                List.of(new SolHints.ValueCount("pro", 140)), null, null, null),
                        new SolHints.FieldHint("amount", "number", false, 0.5, 180, List.of(), "12.5", 0.5, 940L)))),
                true));

        mvc.perform(get("/cassettes/entities/order/sol-hints")
                        .param("from", from.toString()).param("to", to.toString())
                        .param("requestId", java.util.UUID.randomUUID().toString()))
           .andExpect(status().isOk())
           .andExpect(content().json("""
                {"sampledPerEvent":200,"eventsCut":true,"events":[{"name":"checkout","sampled":200,"fields":[
                  {"name":"plan","kind":"text","indexed":false,"present":1.0,"distinct":2,"values":[{"value":"pro","count":140}]},
                  {"name":"amount","kind":"number","indexed":false,"present":0.5,"distinct":180,"values":[],"example":"12.5",
                   "min":0.5,"max":940}]}]}""", org.springframework.test.json.JsonCompareMode.STRICT));
    }

    @Test
    void solHints_aMalformedRequestIdIs400() throws Exception {
        mvc.perform(get("/cassettes/entities/order/sol-hints").param("requestId", "nope"))
           .andExpect(status().isBadRequest());
        verifyNoInteractions(solHintsService);
    }
}
