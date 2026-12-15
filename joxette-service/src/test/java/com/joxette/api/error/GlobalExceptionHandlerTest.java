package com.joxette.api.error;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.mock.web.MockHttpServletResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class GlobalExceptionHandlerTest {

    private final GlobalExceptionHandler handler = new GlobalExceptionHandler();

    static Stream<Arguments> joxetteExceptions() {
        return Stream.of(
                Arguments.of(ResourceNotFoundException.topic("orders"),
                        HttpStatus.NOT_FOUND, ErrorTypes.NOT_FOUND, ErrorCodes.NOT_FOUND),
                Arguments.of(new ValidationException("bad field"),
                        HttpStatus.BAD_REQUEST, ErrorTypes.VALIDATION, ErrorCodes.VALIDATION),
                Arguments.of(ConflictException.topicAlreadyExists("orders"),
                        HttpStatus.CONFLICT, ErrorTypes.CONFLICT, ErrorCodes.CONFLICT),
                Arguments.of(new UpstreamUnavailableException("kafka down"),
                        HttpStatus.SERVICE_UNAVAILABLE, ErrorTypes.UPSTREAM_UNAVAILABLE, ErrorCodes.UPSTREAM_UNAVAILABLE),
                Arguments.of(new InvalidCursorException("bad cursor"),
                        HttpStatus.BAD_REQUEST, ErrorTypes.INVALID_CURSOR, ErrorCodes.INVALID_CURSOR),
                Arguments.of(SnapshotVerificationException.rowCountMismatch(
                                "snap1", java.util.Map.of("general_orders", 5L), java.util.Map.of("general_orders", 2L)),
                        HttpStatus.CONFLICT, ErrorTypes.SNAPSHOT_VERIFICATION_FAILED, ErrorCodes.SNAPSHOT_VERIFICATION_FAILED)
        );
    }

    @ParameterizedTest
    @MethodSource("joxetteExceptions")
    void mapsJoxetteExceptionToProblemDetail(
            JoxetteException ex, HttpStatus expectedStatus, URI expectedType, String expectedErrorCode) {

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/some/path");
        ResponseEntity<ProblemDetail> response = handler.handleJoxette(ex, request);

        assertThat(response.getStatusCode()).isEqualTo(expectedStatus);
        ProblemDetail body = response.getBody();
        assertThat(body).isNotNull();
        assertThat(body.getStatus()).isEqualTo(expectedStatus.value());
        assertThat(body.getType()).isEqualTo(expectedType);
        assertThat(body.getTitle()).isEqualTo(ex.title());
        assertThat(body.getDetail()).isEqualTo(ex.detail());
        assertThat(body.getProperties()).isNotNull();
        assertThat(body.getProperties().get("errorCode")).isEqualTo(expectedErrorCode);
        assertThat(body.getProperties().get("path")).isEqualTo("/some/path");
        assertThat(body.getProperties().get("timestamp")).isNotNull();
    }

    @Test
    void retryAfterIsSentAsWholeSeconds() {
        JoxetteException ex = new UpstreamUnavailableException("busy").withReason("maintenance-busy")
                .withRetryAfter(java.time.Duration.ofMillis(4200));

        ResponseEntity<ProblemDetail> response = handler.handleJoxette(ex, new MockHttpServletRequest("DELETE", "/x"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(response.getHeaders().getFirst(org.springframework.http.HttpHeaders.RETRY_AFTER)).isEqualTo("5");
        assertThat(response.getBody().getProperties().get("reason")).isEqualTo("maintenance-busy");
    }

    @Test
    void noRetryAfterHeaderByDefault() {
        ResponseEntity<ProblemDetail> response =
                handler.handleJoxette(new UpstreamUnavailableException("down"), new MockHttpServletRequest("GET", "/x"));

        assertThat(response.getHeaders().containsHeader(org.springframework.http.HttpHeaders.RETRY_AFTER)).isFalse();
    }

    @Test
    void unhandledExceptionMapsToInternalServerError() {
        HttpServletRequest request = new MockHttpServletRequest("GET", "/boom");
        HttpServletResponse response = new MockHttpServletResponse();

        ResponseEntity<ProblemDetail> result =
                handler.handleUnexpected(new RuntimeException("kaboom"), request, response);

        assertThat(result.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        ProblemDetail body = result.getBody();
        assertThat(body).isNotNull();
        assertThat(body.getType()).isEqualTo(ErrorTypes.INTERNAL);
        assertThat(body.getDetail()).doesNotContain("kaboom");
        assertThat(body.getProperties().get("errorCode")).isEqualTo(ErrorCodes.INTERNAL);
    }

    @Test
    void factoryHelpersProduceCorrectDetail() {
        assertThat(ResourceNotFoundException.topic("orders").detail())
                .isEqualTo("Topic not found: orders");
        assertThat(ResourceNotFoundException.entityType("order").detail())
                .isEqualTo("Entity type not found: order");
        assertThat(ConflictException.topicAlreadyExists("orders").detail())
                .isEqualTo("Topic already registered: orders");
    }

    static Stream<Arguments> upstreamLogging() {
        return Stream.of(
                Arguments.of(UpstreamUnavailableException.telemetryDisabled(), null, false),
                Arguments.of(UpstreamUnavailableException.telemetry("connection refused", new RuntimeException("x")), Level.WARN, false),
                Arguments.of(new UpstreamUnavailableException("kafka down", new RuntimeException("x")), Level.ERROR, true));
    }

    @ParameterizedTest
    @MethodSource("upstreamLogging")
    void telemetry503sAreNotLoggedAtErrorWithAStackTrace(UpstreamUnavailableException ex, Level level, boolean stack) {
        Logger logger = (Logger) LoggerFactory.getLogger(GlobalExceptionHandler.class);
        Level before = logger.getLevel();
        logger.setLevel(Level.INFO);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            handler.handleJoxette(ex, new MockHttpServletRequest("GET", "/v1/telemetry/flow"));
        } finally {
            logger.detachAppender(appender);
            logger.setLevel(before);
        }
        if (level == null) {
            assertThat(appender.list).isEmpty();
        } else {
            assertThat(appender.list).singleElement().satisfies(e -> {
                assertThat(e.getLevel()).isEqualTo(level);
                assertThat(e.getThrowableProxy() != null).isEqualTo(stack);
            });
        }
    }
}
