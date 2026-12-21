package com.joxette.it;

import com.joxette.support.DuckDBTestSupport;
import org.springframework.beans.factory.annotation.Autowired;
import java.sql.Connection;
import java.util.List;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.joxette.api.error.ErrorCodes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end confirmation that mutating endpoints require {@code X-API-Key} when
 * {@code joxette.security.api-key} is set, and that GET requests are never gated.
 * Uses the same embedded Kafka + DuckDB wiring as the other IT tests
 * (see {@code com.joxette.it.ProblemDetailContractIT}).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class ApiKeyAuthenticationIT {

    private static final String API_KEY = "test-only-secret-key";

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.security.api-key", () -> API_KEY);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private Connection duckDB;

    private final ObjectMapper mapper = new ObjectMapper();

    private String url(String path) {
        return "http://localhost:" + port + "/v1" + path;
    }

    // Pins the java.net.http.HttpClient-backed request factory rather than
    // SimpleClientHttpRequestFactory (java.net.HttpURLConnection). With a short POST body and
    // setFixedLengthStreamingMode (which SimpleClientHttpRequestFactory always uses),
    // HttpURLConnection can lose the response body when the server (correctly) sends the 401
    // before consuming the request body — a well-known JDK HttpURLConnection limitation, not a
    // server-side defect: raw java.net.http.HttpClient and curl both read the body fine.
    // The no-op status handler stops 4xx/5xx from throwing so tests can inspect the response.
    private RestClient nonThrowingRestClient() {
        return RestClient.builder()
                .requestFactory(new JdkClientHttpRequestFactory())
                .defaultStatusHandler(status -> true, (request, response) -> { })
                .build();
    }

    @Test
    void postWithoutApiKey_returns401ProblemJson() throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        String body = "{\"type\":\"customer\",\"buckets\":256}";

        ResponseEntity<String> response = nonThrowingRestClient().post()
                .uri(url("/entities"))
                .headers(h -> h.addAll(headers))
                .body(body)
                .retrieve()
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(response.getHeaders().getContentType().toString()).contains("application/problem+json");
        JsonNode node = mapper.readTree(response.getBody());
        assertThat(node.get("errorCode").asText()).isEqualTo(ErrorCodes.UNAUTHORIZED);
        assertThat(node.get("status").asInt()).isEqualTo(401);
        assertThat(node.get("path").asText()).isEqualTo("/v1/entities");
    }

    @Test
    void postWithCorrectApiKey_reachesController() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-API-Key", API_KEY);
        String body = "{\"type\":\"widget\",\"buckets\":256}";

        ResponseEntity<String> response = nonThrowingRestClient().post()
                .uri(url("/entities"))
                .headers(h -> h.addAll(headers))
                .body(body)
                .retrieve()
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    @Test
    void getWithoutApiKey_succeedsUnauthenticated() {
        ResponseEntity<String> response = nonThrowingRestClient().get()
                .uri(url("/entities"))
                .retrieve()
                .toEntity(String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    /**
     * Covers PUT/DELETE/PATCH — {@code postWithoutApiKey_returns401ProblemJson} and
     * {@code postWithCorrectApiKey_reachesController} above only ever exercised POST.
     * Each invocation proves, for one verb, all three cases: missing key rejected,
     * wrong key rejected, and correct key let through to routing.
     *
     * <p>PUT and DELETE target the real {@code /entities/{type}} handlers (pre-created
     * via a fixture POST) so the "correct key" case asserts a genuine 200/204 from the
     * controller, not just "not 401". No endpoint in this API maps PATCH, so for PATCH
     * the "correct key" case asserts 405 Method Not Allowed — proof the request cleared
     * the security filter and reached Spring MVC's handler-method matching, since a
     * request rejected by the filter would never get that far to be method-matched.
     */
    @ParameterizedTest
    @ValueSource(strings = {"PUT", "DELETE", "PATCH"})
    void mutatingVerb_apiKeyEnforcement(String verb) throws Exception {
        String type = "verbtest_" + verb.toLowerCase(java.util.Locale.ROOT);
        String path = "/entities/" + type;
        HttpMethod method = HttpMethod.valueOf(verb);
        String body = "PUT".equals(verb) ? "{\"buckets\":256}" : null;

        if ("PUT".equals(verb) || "DELETE".equals(verb)) {
            createEntityType(type);
        }

        assertRejected(mutate(method, path, null, body), path);
        assertRejected(mutate(method, path, "definitely-the-wrong-key", body), path);

        ResponseEntity<String> accepted = mutate(method, path, API_KEY, body);
        assertThat(accepted.getStatusCode()).isNotEqualTo(HttpStatus.UNAUTHORIZED);
        switch (verb) {
            case "PUT" -> assertThat(accepted.getStatusCode()).isEqualTo(HttpStatus.OK);
            case "DELETE" -> assertThat(accepted.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
            case "PATCH" -> assertThat(accepted.getStatusCode()).isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
            default -> throw new AssertionError("unexpected verb: " + verb);
        }
    }

    /**
     * {@code POST /v1/timeline/requests/{id}/cancel} is the one mutation allowed without a key (a keepalive fetch from
     * the browser carries none); the exemption is exactly that path and verb.
     */
    @Test
    void timelineCancelNeedsNoApiKey() {
        String path = "/timeline/requests/" + java.util.UUID.randomUUID() + "/cancel";
        ResponseEntity<String> response = nonThrowingRestClient().post().uri(url(path)).retrieve().toEntity(String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "POST /entities",
            "POST /timeline/requests/123e4567-e89b-12d3-a456-426614174000/cancel/extra",
            "POST /timeline/requests/a/b/cancel",
            "DELETE /timeline/requests/123e4567-e89b-12d3-a456-426614174000/cancel",
            "PUT /timeline/requests/123e4567-e89b-12d3-a456-426614174000/cancel"})
    void everyOtherMutationStillNeedsTheKey(String request) throws Exception {
        String[] parts = request.split(" ", 2);
        String body = parts[1].equals("/entities") ? "{\"type\":\"nokey\",\"buckets\":256}" : null;
        assertRejected(mutate(HttpMethod.valueOf(parts[0]), parts[1], null, body), parts[1]);
    }

    /**
     * A POST SSE stream completes on an async dispatch; with stateless sessions that dispatch
     * must be authenticated again from the same header, or it is denied after the body is
     * committed and the client sees a broken stream instead of the final event.
     */
    @Test
    void postSseStream_withKeyCompletes_withoutKeyIsRejectedUpFront() throws Exception {
        DuckDBTestSupport.createEntityTable(duckDB, "sse_auth");
        String stream = "{\"id\":\"sse-auth\",\"name\":\"SSE auth\",\"entityType\":\"sse_auth\","
                + "\"entityId\":\"nobody\"}";
        mutate(HttpMethod.DELETE, "/streams/sse-auth", API_KEY, null);
        assertThat(mutate(HttpMethod.POST, "/streams", API_KEY, stream).getStatusCode())
                .isEqualTo(HttpStatus.CREATED);

        String replay = "/streams/sse-auth/replay-to-topic";
        String body = "{\"targetTopic\":\"sse-auth-target\"}";
        assertRejected(mutate(HttpMethod.POST, replay, null, body), replay);

        ResponseEntity<String> ok = nonThrowingRestClient().post()
                .uri(url(replay))
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .header("X-API-Key", API_KEY)
                .body(body)
                .retrieve()
                .toEntity(String.class);
        assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<String> events = ok.getBody().lines().filter(l -> l.startsWith("data:")).toList();
        assertThat(events).isNotEmpty();
        assertThat(events.getLast()).contains("\"status\":\"completed\"");
    }

    private void createEntityType(String type) {
        String body = "{\"type\":\"" + type + "\",\"buckets\":256}";
        ResponseEntity<String> response = mutate(HttpMethod.POST, "/entities", API_KEY, body);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private ResponseEntity<String> mutate(HttpMethod method, String path, String apiKey, String jsonBody) {
        RestClient.RequestBodySpec request = nonThrowingRestClient()
                .method(method)
                .uri(url(path))
                .contentType(MediaType.APPLICATION_JSON);
        if (apiKey != null) {
            request.header("X-API-Key", apiKey);
        }
        if (jsonBody != null) {
            request.body(jsonBody);
        }
        return request.retrieve().toEntity(String.class);
    }

    /** {@code expectedPath} is the unprefixed controller path — the actual request (and
     *  therefore the ProblemDetail's {@code path} field) carries the {@code /v1} prefix
     *  added by {@link #url}. */
    private void assertRejected(ResponseEntity<String> response, String expectedPath) throws Exception {
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(response.getHeaders().getContentType().toString()).contains("application/problem+json");
        JsonNode node = mapper.readTree(response.getBody());
        assertThat(node.get("errorCode").asText()).isEqualTo(ErrorCodes.UNAUTHORIZED);
        assertThat(node.get("status").asInt()).isEqualTo(401);
        assertThat(node.get("path").asText()).isEqualTo("/v1" + expectedPath);
    }
}
