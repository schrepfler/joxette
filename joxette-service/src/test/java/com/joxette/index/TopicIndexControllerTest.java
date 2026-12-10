package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.EntityConfigChanged;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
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
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class TopicIndexControllerTest {

    Connection conn;
    JoxetteProperties props;
    ConfigRepository config;
    FlakyIndexConfigRepository index;
    MessageRouter router;
    ConfigEventBus eventBus;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        index = new FlakyIndexConfigRepository(conn, props);
        config.upsertTopic("feed.v1", "both", false);
        config.upsertTopic("feed.v2", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed.v1", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        config.upsertSource("fixture", "feed.v2", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        index.replaceFields("feed.v2", List.of(new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG)));
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        SchemaManager schema = mock(SchemaManager.class);
        when(schema.isVariantShredding()).thenReturn(true);
        eventBus = mock(ConfigEventBus.class);
        TopicIndexController controller = new TopicIndexController(config, index, router, eventBus, schema, props);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    /** Stamp registration fails while {@code failRegistration} is set (a collision or a failed insert). */
    static final class FlakyIndexConfigRepository extends IndexConfigRepository {
        volatile boolean failRegistration;

        FlakyIndexConfigRepository(Connection conn, JoxetteProperties props) {
            super(conn, props);
        }

        @Override
        public void registerStamp(String stamp, String topic, String canonicalConfig) throws SQLException {
            if (failRegistration) throw new SQLException("simulated registration failure");
            super.registerStamp(stamp, topic, canonicalConfig);
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    private void putFields(String topic, String json, int status) throws Exception {
        mvc.perform(put("/topics/" + topic + "/index/fields").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().is(status));
    }

    @Test
    void put_thenGet_showsTheEffectivePlanAndItsStamp() throws Exception {
        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"},"
                + "{\"name\":\"typeId\",\"source\":\"header\",\"expression\":\"__TypeId__\",\"type\":\"string\"}]", 200);

        mvc.perform(get("/topics/feed.v1/index"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false))
                .andExpect(jsonPath("$.stamp").value(router.snapshot().plan("feed.v1").stamp()))
                .andExpect(jsonPath("$.fields[0].name").value("status"))
                .andExpect(jsonPath("$.fields[1].source").value("header"))
                .andExpect(jsonPath("$.entities[0].type").value("fixture"))
                .andExpect(jsonPath("$.variantShredding").value(true));
        mvc.perform(get("/topics/feed.v1/index/stamps")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].config.topic").value("feed.v1"));
    }

    @Test
    void post_patch_delete() throws Exception {
        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"}]", 200);

        mvc.perform(post("/topics/feed.v1/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"region\",\"source\":\"value\",\"expression\":\"$.region\",\"type\":\"string\",\"position\":0}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.name").value("region"));
        assertThat(index.listFields("feed.v1")).extracting(IndexedFieldConfig::name).containsExactly("region", "status");

        mvc.perform(patch("/topics/feed.v1/index/fields/status").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expression\":\"$.state\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.expression").value("$.state"));
        mvc.perform(patch("/topics/feed.v1/index/fields/nope").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isNotFound());

        mvc.perform(delete("/topics/feed.v1/index/fields/region")).andExpect(status().isNoContent());
        mvc.perform(delete("/topics/feed.v1/index/fields/region")).andExpect(status().isNotFound());
        mvc.perform(get("/topics/missing.topic/index")).andExpect(status().isNotFound());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "uppercase name     | {\"name\":\"Status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"}",
            "jayway-only path   | {\"name\":\"ids\",\"source\":\"value\",\"expression\":\"$..id\",\"type\":\"string\"}",
            "path depth 7       | {\"name\":\"deep\",\"source\":\"value\",\"expression\":\"$.a.b.c.d.e.f.g\",\"type\":\"string\"}",
            "bad header key     | {\"name\":\"h\",\"source\":\"header\",\"expression\":\"x y\",\"type\":\"string\"}",
            "key with expr      | {\"name\":\"k\",\"source\":\"key\",\"expression\":\"$.x\",\"type\":\"string\"}",
            "unknown type       | {\"name\":\"t\",\"source\":\"value\",\"expression\":\"$.t\",\"type\":\"decimal\"}",
            "unknown source     | {\"name\":\"t\",\"source\":\"payload\",\"expression\":\"$.t\",\"type\":\"string\"}"})
    void invalidFields_are400(String name, String field) throws Exception {
        putFields("feed.v1", "[" + field + "]", 400);
    }

    @Test
    void typeStability_currentHistoryAndCrossTopic_are409() throws Exception {
        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"}]", 200);
        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"long\"}]", 409);

        putFields("feed.v1", "[]", 200);
        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"long\"}]", 409);

        putFields("feed.v1", "[{\"name\":\"sportId\",\"source\":\"value\",\"expression\":\"$.sport\",\"type\":\"string\"}]", 409);
    }

    @Test
    void caps_are400() throws Exception {
        props.getIndex().setMaxFieldsPerTopic(1);
        putFields("feed.v1", "[{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"string\"},"
                + "{\"name\":\"b\",\"source\":\"value\",\"expression\":\"$.b\",\"type\":\"string\"}]", 400);
        props.getIndex().setMaxFieldsPerTopic(16);
        props.getIndex().setMaxMembers(1);   // fixture already takes the one member
        putFields("feed.v1", "[{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"string\"}]", 400);
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "case-insensitive collision | [{\"name\":\"sportId\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"},{\"name\":\"sportid\",\"source\":\"value\",\"expression\":\"$.b\",\"type\":\"long\"}] | fields[1].name",
            "exact duplicate            | [{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"},{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.b\",\"type\":\"long\"}] | fields[1].name",
            "name too long              | [{\"name\":\"a234567890123456789012345678901234567890123456789012345678901234\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"}] | fields[0].name",
            "missing name               | [{\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"}] | fields[0].name",
            "missing type               | [{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.a\"}] | type",
            "null element               | [null] | fields"})
    void planRejections_are400WithPerFieldErrors_andWriteNothing(String name, String body, String field) throws Exception {
        mvc.perform(put("/topics/feed.v1/index/fields").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"))
                .andExpect(jsonPath("$.errors[0].field").value(field))
                .andExpect(jsonPath("$.errors[0].message").isNotEmpty());
        assertThat(index.listFields("feed.v1")).isEmpty();
    }

    @Test
    void entityTypeTheIndexCannotName_is409_andWritesNothing() throws Exception {
        config.upsertEntityType("Bad-Type", 4);
        config.upsertSource("Bad-Type", "feed.v1", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.x")));
        router.reload();

        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"}]", 409);
        assertThat(index.listFields("feed.v1")).isEmpty();
    }

    @Test
    void failedStampRegistration_is503_keepsTheStoredConfig_andTheNextReloadApplies() throws Exception {
        index.failRegistration = true;
        mvc.perform(put("/topics/feed.v1/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .content("[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"}]"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"))
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("feed.v1")));
        assertThat(index.listFields("feed.v1")).extracting(IndexedFieldConfig::name).containsExactly("status");
        assertThat(router.snapshot().plan("feed.v1").fields()).isEmpty();
        verify(eventBus).publishEntityConfig(new EntityConfigChanged("*", "index_fields_changed"));

        index.failRegistration = false;
        router.reload();
        assertThat(router.snapshot().plan("feed.v1").fields()).extracting(IndexedFieldConfig::name).containsExactly("status");
    }

    @Test
    void deletingTheLastField_onATopicFeedingAnUnnameableEntityType_is204() throws Exception {
        putFields("feed.v1", "[{\"name\":\"status\",\"source\":\"value\",\"expression\":\"$.status\",\"type\":\"string\"}]", 200);
        config.upsertEntityType("Bad-Type", 4);
        config.upsertSource("Bad-Type", "feed.v1", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.x")));
        router.reload();

        mvc.perform(delete("/topics/feed.v1/index/fields/status")).andExpect(status().isNoContent());
        putFields("feed.v1", "[]", 200);
        assertThat(index.listFields("feed.v1")).isEmpty();
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            // history: seqNo was long under an earlier stamp; seqno is the same member to DuckDB
            "history differs only in case | seqNo | long | seqno | string",
            // sibling: feed.v2 (feeds fixture too) declares sportId long
            "sibling differs only in case | ''    | ''   | sportid | string"})
    void typeChecks_compareNamesCaseInsensitively_409(String name, String earlier, String earlierType, String field,
                                                      String type) throws Exception {
        if (!earlier.isEmpty()) {
            putFields("feed.v1", "[{\"name\":\"" + earlier + "\",\"source\":\"value\",\"expression\":\"$.x\",\"type\":\""
                    + earlierType + "\"}]", 200);
            putFields("feed.v1", "[]", 200);
        }
        putFields("feed.v1", "[{\"name\":\"" + field + "\",\"source\":\"value\",\"expression\":\"$.x\",\"type\":\""
                + type + "\"}]", 409);
    }

    @Test
    void siblingThatDoesNotWriteEntities_isNotTypeChecked() throws Exception {
        config.upsertTopic("feed.v2", "general", false);   // still mapped to fixture, but writes no entity rows
        putFields("feed.v1", "[{\"name\":\"sportId\",\"source\":\"value\",\"expression\":\"$.sport\",\"type\":\"string\"}]", 200);
    }
}
