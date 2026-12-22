package com.joxette.streams.recipes;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.support.DuckDBTestSupport;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class SolRecipeControllerTest {

    private Connection conn;
    private MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        mvc = MockMvcBuilders.standaloneSetup(new SolRecipeController(
                        new SolRecipeRepository(DSL.using(conn, SQLDialect.DUCKDB), conn)))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    private static String body(String name, String template, String appliesTo) {
        return "{\"id\":\"mine\",\"name\":\"" + name + "\",\"template\":\"" + template + "\",\"appliesTo\":[" + appliesTo + "]}";
    }

    @Test
    void lifecycle() throws Exception {
        mvc.perform(get("/sol-recipes")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].builtIn").value(true));
        mvc.perform(post("/sol-recipes").contentType(MediaType.APPLICATION_JSON)
                        .content(body("Mine", "replace {{t:tag}} with null", "\"tag\"")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.placeholders[0].type").value("tag"));
        mvc.perform(post("/sol-recipes").contentType(MediaType.APPLICATION_JSON)
                        .content(body("Mine", "replace {{t:tag}} with null", "\"tag\"")))
                .andExpect(status().isConflict());
        mvc.perform(put("/sol-recipes/mine").contentType(MediaType.APPLICATION_JSON)
                        .content(body("Mine 2", "replace {{t:tag}} with null", "\"tag\"")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.name").value("Mine 2"));
        mvc.perform(get("/sol-recipes/mine")).andExpect(status().isOk());
        mvc.perform(delete("/sol-recipes/mine")).andExpect(status().isNoContent());
        mvc.perform(get("/sol-recipes/mine")).andExpect(status().isNotFound());
    }

    @Test
    void builtInsAreReadOnly() throws Exception {
        mvc.perform(get("/sol-recipes/builtin-keep-where")).andExpect(status().isOk());
        mvc.perform(delete("/sol-recipes/builtin-keep-where")).andExpect(status().isConflict());
        mvc.perform(put("/sol-recipes/builtin-keep-where").contentType(MediaType.APPLICATION_JSON)
                .content(body("x", "replace {{t:tag}} with null", "\"tag\""))).andExpect(status().isConflict());
    }

    @Test
    void listStartsWithTheBuiltInsInOrder() throws Exception {
        String[][] builtIns = {
                {"builtin-keep-where", "Keep only entities where…",
                        "filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}", "tag"},
                {"builtin-start-at", "Start at this step", "replace before({{target:tag}}) with null", "tag"},
                {"builtin-stop-after", "Stop after this step", "replace after({{target:tag}}) with null", "tag"},
                {"builtin-duration", "Keep only slow or fast matches…",
                        "filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}", "tag"},
                {"builtin-remove-repeats", "Remove repeats of this event", "collapse {{event:event}}", "chip"}};

        ResultActions list = mvc.perform(get("/sol-recipes")).andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(builtIns.length));
        for (int i = 0; i < builtIns.length; i++) {
            String at = "$[" + i + "]";
            list.andExpect(jsonPath(at + ".id").value(builtIns[i][0]))
                    .andExpect(jsonPath(at + ".name").value(builtIns[i][1]))
                    .andExpect(jsonPath(at + ".template").value(builtIns[i][2]))
                    .andExpect(jsonPath(at + ".appliesTo", contains(builtIns[i][3])))
                    .andExpect(jsonPath(at + ".builtIn").value(true));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"builtin-cap-pauses", "builtin-fixed-wait", "builtin-remove-events", "builtin-split-on-gap"})
    void removedBuiltInsAre404(String id) throws Exception {
        mvc.perform(get("/sol-recipes/" + id)).andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "filter X[0].{{f:field}} = 1",
            "filter X[0].n {{o:operator}} 1",
            "filter X[0].n = {{v:value}}"})
    void newPlaceholderTypesAreAccepted(String template) throws Exception {
        mvc.perform(post("/sol-recipes").contentType(MediaType.APPLICATION_JSON)
                        .content(body("Mine", template, "\"tag\"")))
                .andExpect(status().isCreated());
    }

    @Test
    void anUnknownPlaceholderTypeListsTheKnownOnes() throws Exception {
        mvc.perform(post("/sol-recipes").contentType(MediaType.APPLICATION_JSON)
                        .content(body("Mine", "replace {{x:place}} with null", "\"tag\"")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"))
                .andExpect(content().string(containsString(
                        "expected one of tag, event, field, operator, value, duration, number, string")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "set {{t:tag}}.pace =|ERR_SOL_PARSE",
            "replace {{x:color}} with null|ERR_VALIDATION"})
    void invalidTemplatesAre400(String template, String code) throws Exception {
        mvc.perform(post("/sol-recipes").contentType(MediaType.APPLICATION_JSON)
                        .content(body("Mine", template, "\"tag\"")))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.errorCode").value(code));
    }
}
