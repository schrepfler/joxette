package com.joxette.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.client.RestClient;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** SOL parse errors surface as positioned RFC 7807 400s. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
class SolErrorsIT {

    @LocalServerPort
    private int port;

    private final RestClient rest = RestClient.create();

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', value = {
            "match A(a >> B(b)|10",
            "'match A(a)\nfilter A[x].y = 1'|20",
            "'match A(a){99999999999}'|11"})
    @SuppressWarnings("unchecked")
    void parseErrorIsPositioned400(String query, int position) {
        Map<String, Object> body = rest.post()
                .uri("http://localhost:" + port + "/v1/cassettes/entities/order/sol-examples")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("query", query))
                .exchange((req, res) -> {
                    assertThat(res.getStatusCode().value()).isEqualTo(400);
                    return res.bodyTo(Map.class);
                });
        assertThat(body.get("errorCode")).isEqualTo("ERR_SOL_PARSE");
        assertThat(body.get("position")).isEqualTo(position);
        assertThat(body.get("type")).isEqualTo("https://joxette.dev/problems/sol-parse");
    }

    @ParameterizedTest(name = "query {0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {"{}", "{\"query\":null}", "{\"query\":\"  \"}"})
    @SuppressWarnings("unchecked")
    void missingQueryIsValidation400(String json) {
        Map<String, Object> body = rest.post()
                .uri("http://localhost:" + port + "/v1/cassettes/entities/order/sol-examples")
                .contentType(MediaType.APPLICATION_JSON)
                .body(json)
                .exchange((req, res) -> {
                    assertThat(res.getStatusCode().value()).isEqualTo(400);
                    return res.bodyTo(Map.class);
                });
        assertThat(body.get("errorCode")).isEqualTo("ERR_VALIDATION");
        assertThat(String.valueOf(body.get("errors"))).contains("query");
    }

    @Test
    @SuppressWarnings("unchecked")
    void wrongParamTypeIsParam400() {
        Map<String, Object> body = rest.post()
                .uri("http://localhost:" + port + "/v1/cassettes/entities/order/sol-examples")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("query", "param cap = 2s\nmatch A(a)", "params", Map.of("cap", 5)))
                .exchange((req, res) -> {
                    assertThat(res.getStatusCode().value()).isEqualTo(400);
                    return res.bodyTo(Map.class);
                });
        assertThat(body.get("errorCode")).isEqualTo("ERR_SOL_PARAM");
        assertThat(body.get("param")).isEqualTo("cap");
        assertThat(body.get("params"))
                .isEqualTo(java.util.List.of(Map.of("name", "cap", "type", "duration", "default", "2s")));
    }
}
