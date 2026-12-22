package com.joxette.streams;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.replay.ReplaySseLauncher;
import com.joxette.replay.ReplayTargetTopics;
import com.joxette.streams.replay.StreamReplayService;
import com.joxette.support.DuckDBTestSupport;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.sql.Connection;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

/** {@code solParams} of the stream endpoints: computed from the SOL text on every answer, never stored. */
class StreamControllerSolParamsTest {

    private static final String SOL = "param cap = 5min\nparam plan = 'pro'\nmatch A(a)";
    private static final String SOL_PARAMS = """
            [{"name":"cap","type":"duration","default":"5min"},{"name":"plan","type":"string","default":"pro"}]""";

    private final ObjectMapper mapper = JsonMapper.builder().build();
    private Connection conn;
    private MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        var repo = new StreamDefinitionRepository(DSL.using(conn, SQLDialect.DUCKDB), mapper, conn);
        mvc = MockMvcBuilders.standaloneSetup(new StreamController(repo, mock(StreamReplayService.class),
                        mock(ReplaySseLauncher.class), mock(ReplayTargetTopics.class)))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    private JsonNode send(MockHttpServletRequestBuilder request, int status) throws Exception {
        MockHttpServletResponse r = mvc.perform(request).andReturn().getResponse();
        assertThat(r.getStatus()).as(r.getContentAsString()).isEqualTo(status);
        return mapper.readTree(r.getContentAsString());
    }

    private JsonNode create(String id, String sol) throws Exception {
        Map<String, Object> body = new HashMap<>(Map.of("id", id, "name", id, "entityType", "order"));
        body.put("sol", sol);
        return send(post("/streams").contentType(MediaType.APPLICATION_JSON)
                .content(mapper.writeValueAsString(body)), 201);
    }

    private String stored() throws Exception {
        try (var st = conn.createStatement(); var rs = st.executeQuery("SELECT definition FROM stream_definitions")) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    @Test
    void everyAnswerListsTheDeclarationsInOrder() throws Exception {
        JsonNode expected = mapper.readTree(SOL_PARAMS);

        assertThat(create("s", SOL).get("solParams")).isEqualTo(expected);
        assertThat(send(get("/streams/s"), 200).get("solParams")).isEqualTo(expected);
        assertThat(send(get("/streams"), 200).get(0).get("solParams")).isEqualTo(expected);
        assertThat(send(get("/streams?entity_type=order"), 200).get(0).get("solParams")).isEqualTo(expected);
        assertThat(stored()).contains("param cap").doesNotContain("solParams");
    }

    @Test
    void solWithoutDeclarationsHasAnEmptyList() throws Exception {
        create("s", "match A(a)");
        assertThat(send(get("/streams/s"), 200).get("solParams")).isEqualTo(mapper.createArrayNode());
    }

    static Stream<String> withoutParams() {
        return Stream.of(null, "", "  ", "nonsense", "param cap = \nmatch A(a)", "match A('a",
                "match A(a)\nfilter " + "(".repeat(200_000));
    }

    @ParameterizedTest
    @MethodSource("withoutParams")
    void noOrBrokenSolLeavesThemOutAndTheStreamsStillLoad(String sol) throws Exception {
        create("a-broken", sol);
        create("b-good", SOL);

        assertThat(send(get("/streams/a-broken"), 200).has("solParams")).isFalse();
        JsonNode all = send(get("/streams"), 200);
        assertThat(all.size()).isEqualTo(2);
        assertThat(all.get(0).has("solParams")).isFalse();
        assertThat(all.get(1).has("solParams")).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "[{\"name\":\"other\",\"type\":\"integer\",\"default\":1}]", "null", "\"junk\""})
    void solParamsInABodyAreIgnored(String sent) throws Exception {
        String fields = "\"name\":\"S\",\"entityType\":\"order\",\"sol\":" + mapper.writeValueAsString(SOL)
                + ",\"solParams\":" + sent + "}";
        JsonNode expected = mapper.readTree(SOL_PARAMS);

        assertThat(send(post("/streams").contentType(MediaType.APPLICATION_JSON)
                .content("{\"id\":\"s\"," + fields), 201).get("solParams")).isEqualTo(expected);
        assertThat(send(put("/streams/s").contentType(MediaType.APPLICATION_JSON)
                .content("{" + fields), 200).get("solParams")).isEqualTo(expected);
        assertThat(stored()).doesNotContain("solParams");
    }

    @Test
    void aStreamReadBackCanBeSentAsItIs() throws Exception {
        create("s", SOL);
        String read = mapper.writeValueAsString(send(get("/streams/s"), 200));

        JsonNode updated = send(put("/streams/s").contentType(MediaType.APPLICATION_JSON).content(read), 200);

        assertThat(updated.get("solParams")).isEqualTo(mapper.readTree(SOL_PARAMS));
        assertThat(stored()).doesNotContain("solParams");
    }
}
