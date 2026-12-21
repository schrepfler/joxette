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
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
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
        mvc.perform(get("/sol-recipes/builtin-cap-pauses")).andExpect(status().isOk());
        mvc.perform(delete("/sol-recipes/builtin-cap-pauses")).andExpect(status().isConflict());
        mvc.perform(put("/sol-recipes/builtin-cap-pauses").contentType(MediaType.APPLICATION_JSON)
                .content(body("x", "replace {{t:tag}} with null", "\"tag\""))).andExpect(status().isConflict());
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
