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
}
