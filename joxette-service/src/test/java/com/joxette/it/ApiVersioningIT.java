package com.joxette.it;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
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
 * Confirms every {@code com.joxette} controller endpoint is now served under {@code /v1},
 * the un-prefixed path 404s, and {@code /actuator/health} remains unprefixed.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class ApiVersioningIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @LocalServerPort
    private int port;

    private RestClient restClient;
    private RestClient nonThrowingRestClient;
    private String baseUrl;

    @BeforeEach
    void setUp() {
        restClient = RestClient.create();
        nonThrowingRestClient = RestClient.builder()
                .defaultStatusHandler(status -> true, (request, response) -> { })
                .build();
        baseUrl = "http://localhost:" + port;
    }

    @Test
    void prefixedTopicsEndpoint_isReachable() {
        ResponseEntity<String> response = restClient.get()
                .uri(baseUrl + "/v1/topics")
                .retrieve()
                .toEntity(String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    @Test
    void unprefixedTopicsEndpoint_returns404() {
        ResponseEntity<String> response = nonThrowingRestClient.get()
                .uri(baseUrl + "/topics")
                .retrieve()
                .toEntity(String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void actuatorHealth_remainsUnprefixed() {
        ResponseEntity<String> response = restClient.get()
                .uri(baseUrl + "/actuator/health")
                .retrieve()
                .toEntity(String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    }
}
