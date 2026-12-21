package com.joxette.it;

import org.junit.jupiter.api.Test;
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

    @Test
    @SuppressWarnings("unchecked")
    void parseErrorIsPositioned400() {
        Map<String, Object> body = rest.post()
                .uri("http://localhost:" + port + "/v1/cassettes/entities/order/sol-examples")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("query", "match A(a >> B(b)"))
                .exchange((req, res) -> {
                    assertThat(res.getStatusCode().value()).isEqualTo(400);
                    return res.bodyTo(Map.class);
                });
        assertThat(body.get("errorCode")).isEqualTo("ERR_SOL_PARSE");
        assertThat(body.get("position")).isEqualTo(10);
        assertThat(body.get("type")).isEqualTo("https://joxette.dev/problems/sol-parse");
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
    }
}
