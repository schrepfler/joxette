package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.RuleListVersion;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class TopicIndexControllerVersionsTest {

    Connection conn;
    TopicIndexControllerTest.FlakyIndexConfigRepository index;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        index = new TopicIndexControllerTest.FlakyIndexConfigRepository(conn, props);
        config.upsertTopic("feed", "general", false);
        index.replaceFields("feed", List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        router.reload();
        TopicIndexController controller = new TopicIndexController(config, index, router, mock(ConfigEventBus.class),
                mock(SchemaManager.class), props);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    String version() throws Exception {
        return RuleListVersion.indexedFields(index.listFields("feed"));
    }

    @Test
    void thePlanCarriesTheStoredFieldsAndTheirVersion() throws Exception {
        mvc.perform(get("/topics/feed/index"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.fieldsVersion").value(version()))
                .andExpect(jsonPath("$.storedFields[0].name").value("status"));
    }

    @ParameterizedTest(name = "If-Match {0}")
    @CsvSource({"current,200", "stale,412", "absent,200", "weak,200", "list,200", "empty,412"})
    void putChecksIfMatch(String which, int expected) throws Exception {
        String v = version();
        var request = put("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                .content("[{\"name\":\"code\",\"source\":\"value\",\"expression\":\"$.code\",\"type\":\"long\"}]");
        switch (which) {
            case "current" -> request.header("If-Match", "\"" + v + "\"");
            case "stale" -> request.header("If-Match", "\"ffffffffffffffff\"");
            case "weak" -> request.header("If-Match", "W/\"" + v + "\"");
            case "list" -> request.header("If-Match", "\"ffffffffffffffff\", \"" + v + "\"");
            case "empty" -> request.header("If-Match", "\"\"");
            default -> { }
        }
        var result = mvc.perform(request).andExpect(status().is(expected));
        if (expected == 200) {
            result.andExpect(header().string("ETag", "\"" + version() + "\"")).andExpect(jsonPath("$[0].name").value("code"));
        } else {
            result.andExpect(jsonPath("$.errorCode").value("ERR_PRECONDITION_FAILED"))
                    .andExpect(jsonPath("$.currentVersion").value(v));
            assertThat(version()).isEqualTo(v);
        }
    }

    /** A stale editor's list is refused for being stale, before it is judged against a stored list it never saw. */
    @Test
    void aStaleIfMatchIs412EvenWhenTheListWouldNotValidate() throws Exception {
        String v = version();
        mvc.perform(put("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .header("If-Match", "\"ffffffffffffffff\"")
                        .content("[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"long\"}]"))
                .andExpect(status().isPreconditionFailed())
                .andExpect(jsonPath("$.currentVersion").value(v));
    }

    @Test
    void postPatchAndDeleteCarryTheNewVersion() throws Exception {
        mvc.perform(post("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"code\",\"source\":\"value\",\"expression\":\"$.code\",\"type\":\"long\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("code"))
                .andExpect(jsonPath("$.type").value("long"))
                .andExpect(jsonPath("$.listVersion").value(version()))
                .andExpect(header().string("ETag", "\"" + version() + "\""));
        mvc.perform(patch("/topics/feed/index/fields/code").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expression\":\"$.c\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.expression").value("$.c"))
                .andExpect(jsonPath("$.listVersion").value(version()))
                .andExpect(header().string("ETag", "\"" + version() + "\""));
        mvc.perform(delete("/topics/feed/index/fields/code"))
                .andExpect(status().isNoContent())
                .andExpect(header().string("ETag", "\"" + version() + "\""));
    }

    @Test
    void aStoredListWhoseStampCannotBeRegisteredIs503WithItsReason() throws Exception {
        index.failRegistration = true;
        mvc.perform(put("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .content("[{\"name\":\"code\",\"source\":\"value\",\"expression\":\"$.code\",\"type\":\"long\"}]"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"))
                .andExpect(jsonPath("$.reason").value("stamp-not-registered"));
        assertThat(index.listFields("feed")).extracting(IndexedFieldConfig::name).containsExactly("code");
    }
}
