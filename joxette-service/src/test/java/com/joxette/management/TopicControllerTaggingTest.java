package com.joxette.management;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.db.SchemaManager;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.ArgumentMatchers.any;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class TopicControllerTaggingTest {

    Connection conn;
    ConfigRepository repo;
    ConfigEventBus eventBus;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.upsertTopic("feed", "both", false);
        repo.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "marketSet", IdSource.VALUE, "$.marketSet")), null);
        eventBus = mock(ConfigEventBus.class);
        TopicController controller = new TopicController(repo, mock(RecordingCoordinator.class), mock(KafkaTopicAdmin.class),
                eventBus, mock(SchemaManager.class));
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    String version() throws Exception {
        return repo.versionedTaggingRules("feed").version();
    }

    void verifyReloads(int count) {
        verify(eventBus, times(count)).publishTopicConfig(new TopicConfigChanged("feed", "updated"));
    }

    @Test
    void getListsRulesWithIdsOrdinalsLabelFromAndTheETag() throws Exception {
        mvc.perform(get("/topics/feed/matchers"))
                .andExpect(status().isOk())
                .andExpect(header().string("ETag", "\"" + version() + "\""))
                .andExpect(jsonPath("$[0].id").isNumber())
                .andExpect(jsonPath("$[0].ordinal").value(0))
                .andExpect(jsonPath("$[0].messageType").value("marketSet"))
                .andExpect(jsonPath("$[0].labelFrom").value("literal"));
    }

    @Test
    void anUnknownTopicIs404() throws Exception {
        mvc.perform(get("/topics/nope/matchers")).andExpect(status().isNotFound());
        mvc.perform(put("/topics/nope/matchers").contentType(MediaType.APPLICATION_JSON).content("[]"))
                .andExpect(status().isNotFound());
        verify(eventBus, never()).publishTopicConfig(any());
    }

    @ParameterizedTest(name = "If-Match {0}")
    @CsvSource({"current,200", "stale,412", "absent,200"})
    void putReplacesTheOrderedList(String which, int expected) throws Exception {
        String v = version();
        var request = put("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                .content("[{\"labelFrom\":\"firstKey\",\"idSource\":\"value\"},"
                        + "{\"labelFrom\":\"value\",\"idSource\":\"header\",\"idExpression\":\"__TypeId__\"}]");
        if (which.equals("current")) request.header("If-Match", "\"" + v + "\"");
        if (which.equals("stale")) request.header("If-Match", "\"ffffffffffffffff\"");
        var result = mvc.perform(request).andExpect(status().is(expected));
        if (expected == 200) {
            result.andExpect(header().string("ETag", "\"" + version() + "\""))
                    .andExpect(jsonPath("$[0].labelFrom").value("firstKey"))
                    .andExpect(jsonPath("$[1].ordinal").value(1));
            verifyReloads(1);
        } else {
            result.andExpect(jsonPath("$.errorCode").value("ERR_PRECONDITION_FAILED"))
                    .andExpect(jsonPath("$.currentVersion").value(v));
            verifyReloads(0);
            assertThat(repo.listTopicMatchers("feed")).extracting(TopicMatcherConfig::messageType).containsExactly("marketSet");
        }
    }

    @Test
    void putKeepsIdsOfListedRulesAndReorders() throws Exception {
        int first = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(put("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("[{\"messageType\":\"new\",\"idSource\":\"key\"},"
                                + "{\"id\":" + first + ",\"messageType\":\"marketSet\",\"idSource\":\"value\",\"idExpression\":\"$.marketSet\"}]"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[1].id").value(first))
                .andExpect(jsonPath("$[1].ordinal").value(1))
                .andExpect(jsonPath("$[0].messageType").value("new"));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "[{\"labelFrom\":\"guess\",\"idSource\":\"key\"}]|labelFrom",
            "[{\"messageType\":\"a\"}]|idSource",
            "[{\"messageType\":\"a\",\"idSource\":\"body\"}]|idSource",
            "[{\"labelFrom\":\"firstKey\",\"idSource\":\"header\",\"idExpression\":\"h\"}]|idSource",
            "[{\"messageType\":\"a\",\"idSource\":\"key\"},{\"messageType\":\"b\",\"idSource\":\"key\"}]|rules",
            "[null]|rules"})
    void anInvalidPutIs400AndChangesNothing(String body, String field) throws Exception {
        mvc.perform(put("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value(field));
        verifyReloads(0);
    }

    @Test
    void postInsertsAtAPosition_orUpdatesTheSingleLiteralRuleOfThatLabel() throws Exception {
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"labelFrom\":\"value\",\"idSource\":\"header\",\"idExpression\":\"__TypeId__\",\"position\":0}"))
                .andExpect(status().isCreated())
                .andExpect(header().string("ETag", "\"" + version() + "\""))
                .andExpect(header().doesNotExist("Deprecation"))
                .andExpect(jsonPath("$.ordinal").value(0))
                .andExpect(jsonPath("$.labelFrom").value("value"))
                .andExpect(jsonPath("$.messageType").doesNotExist())
                .andExpect(jsonPath("$.listVersion").value(version()));
        int id = repo.listTopicMatchers("feed").get(1).id();
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"marketSet\",\"idSource\":\"value\",\"idExpression\":\"$.ms\"}"))
                .andExpect(status().isCreated())
                .andExpect(header().string("Deprecation", "true"))
                .andExpect(header().string("Link", "</v1/topics/feed/matchers/" + id + ">; rel=\"successor-version\""))
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.ordinal").value(1))
                .andExpect(jsonPath("$.idExpression").value("$.ms"))
                .andExpect(jsonPath("$.listVersion").value(version()));
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
        verifyReloads(2);
    }

    @Test
    void theDeprecatedPostRejectsDuplicates400_andAmbiguousLabels409() throws Exception {
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"other\",\"idSource\":\"value\",\"idExpression\":\"$.marketSet\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("rules"));
        repo.replaceTaggingRules("feed", List.of(
                new TopicMatcherConfig("feed", "twice", IdSource.VALUE, "$.a"),
                new TopicMatcherConfig("feed", "twice", IdSource.VALUE, "$.b")), null);
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"twice\",\"idSource\":\"value\",\"idExpression\":\"$.c\"}"))
                .andExpect(status().isConflict());
        mvc.perform(delete("/topics/feed/matchers/twice")).andExpect(status().isConflict());
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
        verifyReloads(0);
    }

    @Test
    void postAtAnOutOfRangePositionIs400() throws Exception {
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"x\",\"idSource\":\"key\",\"position\":5}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("position"));
    }

    @Test
    void patchAndDeleteById_andTheDeprecatedLabelDelete() throws Exception {
        int id = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(patch("/topics/feed/matchers/" + id).contentType(MediaType.APPLICATION_JSON).content("{\"messageType\":\"ms\"}"))
                .andExpect(status().isOk())
                .andExpect(header().string("ETag", "\"" + version() + "\""))
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.messageType").value("ms"))
                .andExpect(jsonPath("$.idExpression").value("$.marketSet"))
                .andExpect(jsonPath("$.listVersion").value(version()));
        mvc.perform(delete("/topics/feed/matchers/ms"))
                .andExpect(status().isNoContent())
                .andExpect(header().string("Deprecation", "true"))
                .andExpect(header().string("Link", "</v1/topics/feed/matchers/" + id + ">; rel=\"successor-version\""))
                .andExpect(header().string("ETag", "\"" + version() + "\""));
        repo.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "x", IdSource.KEY, null)), null);
        int other = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(delete("/topics/feed/matchers/" + other))
                .andExpect(status().isNoContent())
                .andExpect(header().doesNotExist("Deprecation"))
                .andExpect(header().string("ETag", "\"" + version() + "\""));
        assertThat(repo.listTopicMatchers("feed")).isEmpty();
        verifyReloads(3);
    }

    @Test
    void patchToFirstKeyDropsTheStoredExpressionAndLabel() throws Exception {
        int id = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(patch("/topics/feed/matchers/" + id).contentType(MediaType.APPLICATION_JSON).content("{\"labelFrom\":\"firstKey\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.labelFrom").value("firstKey"))
                .andExpect(jsonPath("$.messageType").doesNotExist())
                .andExpect(jsonPath("$.idExpression").doesNotExist());
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource({"PATCH,999", "DELETE,999", "DELETE,noSuchLabel"})
    void anUnknownRuleIs404(String method, String segment) throws Exception {
        var request = method.equals("PATCH")
                ? patch("/topics/feed/matchers/" + segment).contentType(MediaType.APPLICATION_JSON).content("{\"messageType\":\"z\"}")
                : delete("/topics/feed/matchers/" + segment);
        mvc.perform(request).andExpect(status().isNotFound());
        verifyReloads(0);
    }

    @Test
    void theDeprecatedPostTrimsTheLabelBeforeLookingItUp() throws Exception {
        int id = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"  marketSet \",\"idSource\":\"value\",\"idExpression\":\"$.ms\"}"))
                .andExpect(status().isCreated())
                .andExpect(header().string("Deprecation", "true"))
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.messageType").value("marketSet"));
        assertThat(repo.listTopicMatchers("feed")).hasSize(1);
    }

    /** A numeric segment is an id when a rule has it; otherwise it falls back to the deprecated label delete. */
    @ParameterizedTest(name = "label {0}")
    @CsvSource({"404", "0123"})
    void aNumericSegmentMatchingNoIdFallsBackToTheLabel(String label) throws Exception {
        repo.replaceTaggingRules("feed", List.of(
                new TopicMatcherConfig("feed", label, IdSource.VALUE, "$.a"),
                new TopicMatcherConfig("feed", "keep", IdSource.VALUE, "$.b")), null);
        assertThat(repo.listTopicMatchers("feed")).extracting(TopicMatcherConfig::id).doesNotContain(Integer.parseInt(label));
        mvc.perform(delete("/topics/feed/matchers/" + label))
                .andExpect(status().isNoContent())
                .andExpect(header().string("Deprecation", "true"));
        assertThat(repo.listTopicMatchers("feed")).extracting(TopicMatcherConfig::messageType).containsExactly("keep");
        verifyReloads(1);
    }

    @Test
    void aNumericSegmentThatIsAnIdWinsOverALabel() throws Exception {
        repo.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "keep", IdSource.VALUE, "$.b")), null);
        int keepId = repo.listTopicMatchers("feed").getFirst().id();
        repo.replaceTaggingRules("feed", List.of(
                new TopicMatcherConfig("feed", keepId, null, "keep", LabelFrom.LITERAL, IdSource.VALUE, "$.b"),
                new TopicMatcherConfig("feed", String.valueOf(keepId), IdSource.VALUE, "$.a")), null);
        mvc.perform(delete("/topics/feed/matchers/" + keepId))
                .andExpect(status().isNoContent())
                .andExpect(header().doesNotExist("Deprecation"));
        assertThat(repo.listTopicMatchers("feed")).extracting(TopicMatcherConfig::messageType).containsExactly(String.valueOf(keepId));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "PUT|[{\"labelFrom\":\"guess\",\"idSource\":\"nope\"}]",
            "PUT|[null]",
            "POST|{\"labelFrom\":\"guess\",\"idSource\":\"nope\"}",
            "PATCH|{\"labelFrom\":\"guess\",\"idSource\":\"nope\"}"})
    void anUnknownTopicIs404BeforeTheBodyIsValidated(String method, String body) throws Exception {
        var request = switch (method) {
            case "PUT" -> put("/topics/nope/matchers");
            case "POST" -> post("/topics/nope/matchers");
            default -> patch("/topics/nope/matchers/1");
        };
        mvc.perform(request.contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isNotFound());
    }

    @Test
    void anUnknownLabelSourceIs400() throws Exception {
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"labelFrom\":\"guess\",\"idSource\":\"value\",\"idExpression\":\"$.a\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("labelFrom"));
    }
}
