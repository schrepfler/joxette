package com.joxette.management;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class EntityControllerMatchersTest {

    Connection conn;
    ConfigRepository repo;
    MockMvc mvc;
    ListAppender<ILoggingEvent> logs;
    Logger controllerLogger;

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

        controllerLogger = (Logger) LoggerFactory.getLogger(EntityController.class);
        logs = new ListAppender<>();
        logs.start();
        controllerLogger.addAppender(logs);
    }

    @AfterEach
    void tearDown() throws Exception {
        controllerLogger.detachAppender(logs);
        conn.close();
    }

    private List<MatcherConfig> stored() throws Exception {
        return repo.listMatchers("fixture", "feed");
    }

    private long deprecationWarnings() {
        return logs.list.stream()
                .filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().startsWith("Deprecated"))
                .count();
    }

    @Test
    void put_replacesTheOrderedList_keepingIds() throws Exception {
        List<MatcherConfig> before = stored();
        String body = "[{\"id\":" + before.get(1).id() + ",\"messageType\":\"resultSet\",\"idSource\":\"value\",\"idExpression\":\"$.resultSet.fixtureId\"},"
                + "{\"idSource\":\"header\",\"idExpression\":\"fixture-id\"},"
                + "{\"id\":" + before.get(0).id() + ",\"messageType\":\"marketSet\",\"idSource\":\"value\",\"idExpression\":\"$.marketSet.fixtureId\"}]";

        mvc.perform(put("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(before.get(1).id()))
                .andExpect(jsonPath("$[1].ordinal").value(1))
                .andExpect(jsonPath("$[1].messageType").doesNotExist())
                .andExpect(jsonPath("$[2].id").value(before.get(0).id()));
    }

    @Test
    void put_onAnUnknownSource_is404_andWritesNothing() throws Exception {
        mvc.perform(put("/entities/fixture/sources/nope/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("[{\"idSource\":\"key\"}]"))
                .andExpect(status().isNotFound());
        assertThat(repo.listMatchers("fixture", "nope")).isEmpty();
    }

    @Test
    void put_ofTheListAsStored_withLegacyDuplicates_is400_namingTheCollidingEntries() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("""
                    INSERT INTO entity_source_mappings (entity_type, topic, mode) VALUES ('fixture', 'legacy', 'both');
                    INSERT INTO entity_source_matchers (entity_type, topic, ordinal, message_type, id_source, id_expression)
                    VALUES ('fixture', 'legacy', 0, 'a', 'value', '$.id'),
                           ('fixture', 'legacy', 1, 'k', 'key', NULL),
                           ('fixture', 'legacy', 2, 'b', 'value', '$.id')""");
        }
        List<MatcherConfig> legacy = repo.listMatchers("fixture", "legacy");
        StringBuilder body = new StringBuilder("[");
        for (MatcherConfig m : legacy) {
            if (body.length() > 1) body.append(',');
            body.append("{\"id\":").append(m.id()).append(",\"messageType\":\"").append(m.messageType())
                    .append("\",\"idSource\":\"").append(m.idSource().getValue()).append('"');
            if (m.idExpression() != null) body.append(",\"idExpression\":\"").append(m.idExpression()).append('"');
            body.append('}');
        }
        body.append(']');

        mvc.perform(put("/entities/fixture/sources/legacy/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content(body.toString()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(allOf(
                        containsString("duplicate"),
                        containsString("[0] (id " + legacy.get(0).id() + ", messageType 'a')"),
                        containsString("[2] (id " + legacy.get(2).id() + ", messageType 'b')"),
                        containsString("value $.id"))));
        assertThat(repo.listMatchers("fixture", "legacy")).isEqualTo(legacy);
    }

    @Test
    void post_withPosition_inserts_andPatch_changesInPlace() throws Exception {
        mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idSource\":\"key\",\"position\":0}"))
                .andExpect(status().isCreated())
                .andExpect(header().doesNotExist("Deprecation"))
                .andExpect(jsonPath("$.ordinal").value(0));
        int id = stored().getFirst().id();

        mvc.perform(patch("/entities/fixture/sources/feed/matchers/" + id).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"byKey\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.ordinal").value(0))
                .andExpect(jsonPath("$.messageType").value("byKey"));
        assertThat(stored()).hasSize(3);
    }

    @ParameterizedTest(name = "{0} {1} -> {3}")
    @CsvSource(delimiter = '|', value = {
            "POST  | /entities/fixture/sources/feed/matchers     | {\"messageType\":\"x\"}          | 400",
            "POST  | /entities/fixture/sources/feed/matchers     | {\"idSource\":\"payload\"}       | 400",
            "POST  | /entities/fixture/sources/feed/matchers     | {\"idSource\":\"key\",\"position\":9} | 400",
            "POST  | /entities/nope/sources/feed/matchers        | {\"idSource\":\"key\"}           | 404",
            "PATCH | /entities/fixture/sources/feed/matchers/999 | {\"messageType\":\"x\"}          | 404",
            "PATCH | /entities/fixture/sources/feed/matchers/ID0 | {\"idSource\":\"payload\"}       | 400",
            "PUT   | /entities/fixture/sources/feed/matchers     | [null]                           | 400",
            "PUT   | /entities/fixture/sources/feed/matchers     | [{\"id\":999,\"idSource\":\"key\"}] | 400",
            "PUT   | /entities/nope/sources/feed/matchers        | []                               | 404",
    })
    void invalidWrites_areRejected_andChangeNothing(String method, String path, String body, int status) throws Exception {
        List<MatcherConfig> before = stored();
        String url = path.replace("ID0", String.valueOf(before.getFirst().id()));
        var request = switch (method) {
            case "POST" -> post(url);
            case "PUT" -> put(url);
            default -> patch(url);
        };
        mvc.perform(request.contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().is(status));
        assertThat(stored()).isEqualTo(before);
    }

    @Test
    void post_withAnExistingLabel_updatesThatMatcher_deprecated() throws Exception {
        int id = stored().getFirst().id();

        mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"marketSet\",\"idSource\":\"value\",\"idExpression\":\"$.m.fixtureId\"}"))
                .andExpect(status().isCreated())
                .andExpect(header().string("Deprecation", "true"))
                .andExpect(header().string("Link", "</v1/entities/fixture/sources/feed/matchers/" + id + ">; rel=\"successor-version\""))
                .andExpect(jsonPath("$.id").value(id));
        assertThat(stored()).hasSize(2);
        assertThat(stored().getFirst().idExpression()).isEqualTo("$.m.fixtureId");
    }

    @Test
    void post_withANewLabel_appends_withoutDeprecation() throws Exception {
        mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"coverage\",\"idSource\":\"header\",\"idExpression\":\"fixture-id\"}"))
                .andExpect(status().isCreated())
                .andExpect(header().doesNotExist("Deprecation"))
                .andExpect(jsonPath("$.ordinal").value(2));
        assertThat(deprecationWarnings()).isZero();
    }

    @Test
    void deprecatedPaths_logOneWarnPerRouteAndPair_notOnePerRequest() throws Exception {
        for (String expression : List.of("$.a", "$.b", "$.c")) {
            mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                            .content("{\"messageType\":\"marketSet\",\"idSource\":\"value\",\"idExpression\":\"" + expression + "\"}"))
                    .andExpect(status().isCreated());
        }
        assertThat(deprecationWarnings()).isEqualTo(1);

        mvc.perform(delete("/entities/fixture/sources/feed/matchers/resultSet")).andExpect(status().isNoContent());
        assertThat(deprecationWarnings()).isEqualTo(2);
    }

    @ParameterizedTest(name = "DELETE {0} -> {1}")
    @CsvSource({"resultSet, 204", "nope, 404", "999999, 404"})
    void delete_byLabelOrId(String segment, int status) throws Exception {
        int resultSetId = stored().get(1).id();
        var result = mvc.perform(delete("/entities/fixture/sources/feed/matchers/" + segment))
                .andExpect(status().is(status));
        if (status == 204) {
            result.andExpect(header().string("Deprecation", "true"))
                    .andExpect(header().string("Link",
                            "</v1/entities/fixture/sources/feed/matchers/" + resultSetId + ">; rel=\"successor-version\""));
            assertThat(stored()).extracting(MatcherConfig::messageType).containsExactly("marketSet");
        } else {
            assertThat(stored()).hasSize(2);
        }
    }

    /** A numeric segment is an id when a matcher has it; otherwise it falls back to the deprecated label delete. */
    @ParameterizedTest(name = "label {0}")
    @CsvSource({"404", "0123"})
    void delete_aNumericSegmentMatchingNoId_fallsBackToTheLabel(String label) throws Exception {
        repo.insertMatcher("fixture", "feed", new MatcherConfig(label, IdSource.HEADER, "h"), null);
        assertThat(stored()).extracting(MatcherConfig::id).doesNotContain(Integer.parseInt(label));
        mvc.perform(delete("/entities/fixture/sources/feed/matchers/" + label))
                .andExpect(status().isNoContent())
                .andExpect(header().string("Deprecation", "true"));
        assertThat(stored()).extracting(MatcherConfig::messageType).containsExactly("marketSet", "resultSet");
    }

    @Test
    void delete_aNumericSegmentThatIsAnId_winsOverALabel() throws Exception {
        int id = stored().getFirst().id();
        repo.insertMatcher("fixture", "feed", new MatcherConfig(String.valueOf(id), IdSource.HEADER, "h"), null);
        mvc.perform(delete("/entities/fixture/sources/feed/matchers/" + id))
                .andExpect(status().isNoContent())
                .andExpect(header().doesNotExist("Deprecation"));
        assertThat(stored()).extracting(MatcherConfig::messageType).containsExactly("resultSet", String.valueOf(id));
    }

    @Test
    void delete_byNumericId_andLabelSharedByTwo_isConflict() throws Exception {
        int id = stored().getFirst().id();
        mvc.perform(delete("/entities/fixture/sources/feed/matchers/" + id)).andExpect(status().isNoContent())
                .andExpect(header().doesNotExist("Deprecation"));
        assertThat(stored()).extracting(MatcherConfig::ordinal).containsExactly(0);

        repo.insertMatcher("fixture", "feed", new MatcherConfig("resultSet", IdSource.HEADER, "rs"), null);
        mvc.perform(delete("/entities/fixture/sources/feed/matchers/resultSet")).andExpect(status().isConflict());
        mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"resultSet\",\"idSource\":\"key\"}"))
                .andExpect(status().isConflict());
        assertThat(stored()).hasSize(2);
    }
}
