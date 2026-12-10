package com.joxette.management;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.db.SchemaManager;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.replay.KnownEntitiesRepository;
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

import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class EntityControllerVersionsTest {

    Connection conn;
    ConfigRepository repo;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.upsertEntityType("fixture", 16);
        repo.upsertSource("fixture", "feed", "both", List.of(
                new MatcherConfig("marketSet", IdSource.VALUE, "$.marketSet.fixtureId"),
                new MatcherConfig("resultSet", IdSource.VALUE, "$.resultSet.fixtureId")));
        EntityController controller = new EntityController(repo, mock(SchemaManager.class), mock(ConfigEventBus.class),
                mock(KnownEntitiesRepository.class), conn, null, null);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    String version() throws Exception {
        return RuleListVersion.entityMatchers(repo.listMatchers("fixture", "feed"));
    }

    @Test
    void getReturnsTheListWithItsVersionAndETag() throws Exception {
        String v = version();
        mvc.perform(get("/entities/fixture/sources/feed/matchers"))
                .andExpect(status().isOk())
                .andExpect(header().string("ETag", "\"" + v + "\""))
                .andExpect(jsonPath("$.version").value(v))
                .andExpect(jsonPath("$.matchers[0].messageType").value("marketSet"))
                .andExpect(jsonPath("$.matchers[1].ordinal").value(1));
    }

    @Test
    void getOfAnUnknownSourceIs404() throws Exception {
        mvc.perform(get("/entities/fixture/sources/nope/matchers")).andExpect(status().isNotFound());
    }

    @Test
    void sourcesCarryTheirMatchersVersion() throws Exception {
        mvc.perform(get("/entities/fixture/sources"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].matchersVersion").value(version()));
    }

    @ParameterizedTest(name = "If-Match {0}")
    @CsvSource({"current,200", "stale,412", "absent,200", "weak,200"})
    void putChecksIfMatch(String which, int expected) throws Exception {
        String v = version();
        String body = "[{\"idSource\":\"header\",\"idExpression\":\"fixture-id\"}]";
        var request = put("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON).content(body);
        switch (which) {
            case "current" -> request.header("If-Match", "\"" + v + "\"");
            case "stale" -> request.header("If-Match", "\"0000000000000000\"");
            case "weak" -> request.header("If-Match", "W/\"" + v + "\"");
            default -> { }
        }
        var result = mvc.perform(request).andExpect(status().is(expected));
        if (expected == 200) {
            String after = version();
            result.andExpect(header().string("ETag", "\"" + after + "\""))
                    .andExpect(jsonPath("$[0].idExpression").value("fixture-id"));
        } else {
            result.andExpect(jsonPath("$.errorCode").value("ERR_PRECONDITION_FAILED"))
                    .andExpect(jsonPath("$.currentVersion").value(v));
            org.assertj.core.api.Assertions.assertThat(version()).isEqualTo(v);
        }
    }

    @Test
    void postAndPatchCarryTheListVersion() throws Exception {
        String afterPost = mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idSource\":\"key\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.listVersion").value(version()))
                .andExpect(header().string("ETag", "\"" + version() + "\""))
                .andReturn().getResponse().getContentAsString();
        int id = repo.listMatchers("fixture", "feed").get(2).id();
        mvc.perform(patch("/entities/fixture/sources/feed/matchers/" + id).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"byKey\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messageType").value("byKey"))
                .andExpect(jsonPath("$.listVersion").value(version()));
        org.assertj.core.api.Assertions.assertThat(afterPost).contains("listVersion");
    }

    @Test
    void deleteAnswers204WithTheNewVersionAsETag() throws Exception {
        int id = repo.listMatchers("fixture", "feed").getFirst().id();
        mvc.perform(delete("/entities/fixture/sources/feed/matchers/" + id))
                .andExpect(status().isNoContent())
                .andExpect(header().string("ETag", "\"" + version() + "\""));
    }
}
