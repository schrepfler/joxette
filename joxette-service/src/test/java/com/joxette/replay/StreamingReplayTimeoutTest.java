package com.joxette.replay;

import com.joxette.config.JoxetteProperties;
import com.joxette.config.WebConfig;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Long streaming replay responses against a real Tomcat.
 *
 * <p>Regression: {@code StreamingResponseBody} (NDJSON) responses inherited the
 * container's default async timeout (Tomcat: 30 s). When it fired, Spring
 * interrupted the stream and completed the response, so a long NDJSON replay
 * ended mid-body without the {@code _error} frame. Here
 * {@code spring.mvc.async.request-timeout} stands in for that default at a
 * value small enough for a unit test; every stream runs for well past it.
 *
 * <p>The streams come from a test controller driving {@link SseReplayHandler},
 * the same handler and return types the cassette endpoints use, so the test
 * needs no DuckDB or Kafka.
 */
class StreamingReplayTimeoutTest {

    /** Records per stream; with {@link #RECORD_PAUSE_MS} a stream runs for ~2.4 s. */
    static final int RECORDS = 40;
    static final long RECORD_PAUSE_MS = 60;

    private static final ObjectMapper JSON = JsonMapper.builder().build();
    private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    @Nested
    @SpringBootTest(classes = StreamingTestApp.class,
            webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = "spring.mvc.async.request-timeout=300ms")
    class DefaultStreamTimeout {

        @LocalServerPort int port;

        @ParameterizedTest(name = "{0}")
        @CsvSource({
                "ndjson,        application/x-ndjson",
                "ndjson-follow, application/x-ndjson",
                "sse,           text/event-stream",
                "sse-follow,    text/event-stream",
        })
        void longStreamIsDeliveredCompletely(String path, String accept) throws Exception {
            HttpResponse<String> response = HTTP.send(
                    request(port, path + "?n=" + RECORDS, accept),
                    HttpResponse.BodyHandlers.ofString());

            assertThat(response.statusCode()).isEqualTo(200);
            String body = response.body();
            assertThat(body).endsWith("\n");
            assertThat(body).doesNotContain("_error").doesNotContain("event:error");
            List<Integer> seqs = dataLines(body, accept).stream()
                    .map(line -> JSON.readTree(line))
                    .filter(node -> node.has("seq"))
                    .map(node -> node.get("seq").asInt())
                    .toList();
            assertThat(seqs).hasSize(RECORDS);
            assertThat(seqs.getLast()).isEqualTo(RECORDS - 1);
        }

        @ParameterizedTest(name = "{0}")
        @CsvSource({
                "endless-ndjson, application/x-ndjson",
                "endless-sse,    text/event-stream",
        })
        void linesArriveAsWrittenAndClientDisconnectStopsTheStream(String path, String accept) throws Exception {
            TestStreamController.endlessStopped.set(false);
            HttpResponse<InputStream> response = HTTP.send(
                    request(port, path, accept), HttpResponse.BodyHandlers.ofInputStream());
            try (InputStream in = response.body();
                 var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                for (int i = 0; i < 3; i++) {
                    assertThat(reader.readLine()).isNotNull();
                }
                // The lines arrived while the stream was still running: each was flushed
                // as written, not held in the response buffer until the stream ended.
                assertThat(TestStreamController.endlessStopped).isFalse();
            }
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(TestStreamController.endlessStopped).isTrue());
        }
    }

    @Nested
    @SpringBootTest(classes = StreamingTestApp.class,
            webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = "joxette.replay.stream-timeout=300ms")
    class ConfiguredStreamTimeout {

        @LocalServerPort int port;

        /**
         * {@code ndjson-slow-write} spends its time serialising records (inside the write
         * path) instead of between them, so the interrupt Spring sends on timeout lands
         * there and is swallowed by the next write (Spring's response lock ignores
         * interrupts); the stream must stop on the timeout anyway.
         */
        @ParameterizedTest(name = "{0}")
        @CsvSource({"ndjson", "ndjson-follow", "ndjson-slow-write"})
        void streamCutByTheConfiguredTimeoutEndsWithAnErrorFrame(String path) throws Exception {
            HttpResponse<String> response = HTTP.send(
                    request(port, path + "?n=" + RECORDS, "application/x-ndjson"),
                    HttpResponse.BodyHandlers.ofString());

            String body = response.body();
            assertThat(body).endsWith("\n");
            List<String> lines = body.lines().toList();
            // Stopped well before the end (timeout check granularity is ~1 s; the
            // stream would take ~2.4 s), then one terminal line.
            assertThat(lines).hasSizeLessThan(RECORDS);
            for (String line : lines) {
                JSON.readTree(line); // every line is complete JSON, none cut mid-line
            }
            JsonNode last = JSON.readTree(lines.getLast());
            assertThat(last.has("_error")).as("terminal line: %s", lines.getLast()).isTrue();
            assertThat(last.get("_error").get("errorCode").asString()).isEqualTo("ERR_STREAM_INTERRUPTED");
            assertThat(last.get("_error").get("status").asInt()).isEqualTo(503);
            assertThat(last.get("_error").get("detail").asString()).contains("joxette.replay.stream-timeout");
        }

        /**
         * Backstop: the stream is blocked in one call past the deadline, so it cannot
         * check its cancellation. The container's timeout interrupts it; the call
         * returns (swallowing the interrupt, as Spring's write lock does), and the stream
         * stops and writes its frame within the grace period.
         */
        @Test
        void streamBlockedInOneCallIsEndedByTheContainerTimeoutWithAFrame() throws Exception {
            var response = HTTP.sendAsync(request(port, "ndjson-blocked?until=interrupt", "application/x-ndjson"),
                    HttpResponse.BodyHandlers.ofString());
            await().atMost(15, TimeUnit.SECONDS).until(response::isDone);

            List<String> lines = response.get().body().lines().toList();
            assertThat(lines).hasSize(2);
            assertThat(JSON.readTree(lines.get(0)).get("seq").asInt()).isZero();
            JsonNode error = JSON.readTree(lines.get(1)).get("_error");
            assertThat(error.get("errorCode").asString()).isEqualTo("ERR_STREAM_INTERRUPTED");
            assertThat(error.get("detail").asString()).contains("joxette.replay.stream-timeout");
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(TestStreamController.blockedStopped).isTrue());
        }

        /**
         * Backstop, worst case: the call ignores the interrupt and outlasts the grace
         * period. The response still completes (without a frame), and the stream stops
         * once the call returns.
         */
        @Test
        void streamStuckPastTheGraceIsCompletedWithoutAFrame() throws Exception {
            TestStreamController.gate.set(false);
            try {
                var response = HTTP.sendAsync(request(port, "ndjson-blocked?until=gate", "application/x-ndjson"),
                        HttpResponse.BodyHandlers.ofString());
                await().atMost(20, TimeUnit.SECONDS).until(response::isDone);

                List<String> lines = response.get().body().lines().toList();
                assertThat(lines).hasSize(1);
                assertThat(JSON.readTree(lines.get(0)).get("seq").asInt()).isZero();
                assertThat(TestStreamController.blockedStopped).as("still stuck in the call").isFalse();
            } finally {
                TestStreamController.gate.set(true);
            }
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(TestStreamController.blockedStopped).isTrue());
        }

        /**
         * The timeout runs from the start of the request, so a scheduled replay's wait
         * counts toward it: a delay longer than the timeout ends the stream before any
         * record, and the scheduled replay is failed (removed).
         */
        @Test
        void scheduledWaitCountsTowardTheStreamTimeout() throws Exception {
            TestStreamController.scheduledStreamed.set(false);
            HttpResponse<String> response = HTTP.send(
                    request(port, "ndjson-scheduled?delayMs=10000", "application/x-ndjson"),
                    HttpResponse.BodyHandlers.ofString());

            List<String> lines = response.body().lines().toList();
            assertThat(lines).hasSize(2);
            assertThat(JSON.readTree(lines.get(0)).get("event").asString()).isEqualTo("scheduled");
            JsonNode error = JSON.readTree(lines.get(1)).get("_error");
            assertThat(error.get("errorCode").asString()).isEqualTo("ERR_STREAM_INTERRUPTED");
            assertThat(error.get("detail").asString()).contains("joxette.replay.stream-timeout");
            assertThat(TestStreamController.scheduledStreamed).as("no record streamed").isFalse();
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(TestStreamController.scheduled.list()).isEmpty());
        }
    }

    private static HttpRequest request(int port, String pathAndQuery, String accept) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/streaming-test/" + pathAndQuery))
                .header("Accept", accept)
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();
    }

    /** NDJSON: every line. SSE: the payload of every {@code data:} line. */
    private static List<String> dataLines(String body, String accept) {
        if (accept.contains("ndjson")) {
            return body.lines().toList();
        }
        return body.lines()
                .filter(line -> line.startsWith("data:"))
                .map(line -> line.substring("data:".length()))
                .toList();
    }

    private static void pause() {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(RECORD_PAUSE_MS));
    }

    @Configuration(proxyBeanMethods = false)
    @ImportAutoConfiguration({
            TomcatServletWebServerAutoConfiguration.class,
            DispatcherServletAutoConfiguration.class,
            WebMvcAutoConfiguration.class,
            HttpMessageConvertersAutoConfiguration.class,
            JacksonAutoConfiguration.class,
    })
    @EnableConfigurationProperties(JoxetteProperties.class)
    @Import({WebConfig.class, SseReplayHandler.class, ScheduledReplayService.class, TestStreamController.class})
    static class StreamingTestApp {
    }

    @RestController
    @org.springframework.web.bind.annotation.RequestMapping("/streaming-test")
    static class TestStreamController {

        static final AtomicBoolean endlessStopped = new AtomicBoolean();
        static final AtomicBoolean blockedStopped = new AtomicBoolean();
        static final AtomicBoolean gate = new AtomicBoolean(true);
        static final AtomicBoolean scheduledStreamed = new AtomicBoolean();
        static volatile ScheduledReplayService scheduled;

        private final SseReplayHandler handler;

        TestStreamController(SseReplayHandler handler, ScheduledReplayService scheduledReplays) {
            this.handler = handler;
            scheduled = scheduledReplays;
        }

        /**
         * One long call that cannot check the stream's cancellation. {@code interrupt}:
         * returns when the thread is interrupted, clearing the interrupt.
         * {@code gate}: ignores interrupts and returns only once {@link #gate} opens.
         */
        private static void blockingCall(String until) {
            while (true) {
                boolean interrupted = Thread.interrupted();
                if (until.equals("interrupt") ? interrupted : gate.get()) {
                    return;
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
        }

        @GetMapping(value = "/ndjson-blocked", produces = "application/x-ndjson")
        ResponseEntity<StreamingResponseBody> ndjsonBlocked(@RequestParam String until) {
            blockedStopped.set(false);
            return ResponseEntity.ok().contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(handler.<Map<String, Object>>streamNdjson(sink -> {
                        try {
                            sink.accept(Map.of("seq", 0));
                            blockingCall(until);
                            sink.accept(Map.of("seq", 1));
                        } finally {
                            blockedStopped.set(true);
                        }
                    }));
        }

        @GetMapping(value = "/ndjson-scheduled", produces = "application/x-ndjson")
        ResponseEntity<StreamingResponseBody> ndjsonScheduled(@RequestParam long delayMs) {
            java.time.Instant at = java.time.Instant.now().plusMillis(delayMs);
            String id = scheduled.registerTopicReplay("t", at, null, null, null, null, null);
            return ResponseEntity.ok().contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(handler.<Map<String, Object>>streamNdjsonScheduled(id, at, scheduled, sink -> {
                        scheduledStreamed.set(true);
                        sink.accept(Map.of("seq", 0));
                    }));
        }

        private static void emit(int n, java.util.function.Consumer<Map<String, Object>> sink) {
            for (int i = 0; i < n; i++) {
                sink.accept(Map.of("seq", i));
                pause();
            }
        }

        private static void endless(java.util.function.Consumer<Map<String, Object>> sink) {
            try {
                for (int i = 0; ; i++) {
                    sink.accept(Map.of("seq", i));
                    pause();
                }
            } finally {
                endlessStopped.set(true);
            }
        }

        @GetMapping(value = "/ndjson", produces = "application/x-ndjson")
        ResponseEntity<StreamingResponseBody> ndjson(@RequestParam int n) {
            return ResponseEntity.ok().contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(handler.<Map<String, Object>>streamNdjson(sink -> emit(n, sink)));
        }

        @GetMapping(value = "/ndjson-follow", produces = "application/x-ndjson")
        ResponseEntity<StreamingResponseBody> ndjsonFollow(@RequestParam int n) {
            return ResponseEntity.ok().contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(handler.<Map<String, Object>>streamNdjsonFollow(Duration.ofSeconds(1), () -> { },
                            (sink, hooks) -> {
                                hooks.onHistoricalEnd();
                                emit(n, sink);
                            }));
        }

        @GetMapping(value = "/sse", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
        SseEmitter sse(@RequestParam int n) {
            return handler.<Map<String, Object>>streamSse(sink -> emit(n, sink));
        }

        @GetMapping(value = "/sse-follow", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
        SseEmitter sseFollow(@RequestParam int n) {
            return handler.<Map<String, Object>>streamSseFollow(Duration.ofSeconds(1), () -> { },
                    (sink, hooks) -> {
                        hooks.onHistoricalEnd();
                        emit(n, sink);
                    });
        }

        /** Serialising each record takes {@link #RECORD_PAUSE_MS}; nothing pauses between records. */
        public static final class SlowToWrite {
            private final int seq;

            SlowToWrite(int seq) {
                this.seq = seq;
            }

            public int getSeq() {
                pause();
                return seq;
            }
        }

        @GetMapping(value = "/ndjson-slow-write", produces = "application/x-ndjson")
        ResponseEntity<StreamingResponseBody> ndjsonSlowWrite(@RequestParam int n) {
            return ResponseEntity.ok().contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(handler.<SlowToWrite>streamNdjson(sink -> {
                        for (int i = 0; i < n; i++) {
                            sink.accept(new SlowToWrite(i));
                        }
                    }));
        }

        @GetMapping(value = "/endless-ndjson", produces = "application/x-ndjson")
        ResponseEntity<StreamingResponseBody> endlessNdjson() {
            return ResponseEntity.ok().contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(handler.<Map<String, Object>>streamNdjson(TestStreamController::endless));
        }

        @GetMapping(value = "/endless-sse", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
        SseEmitter endlessSse() {
            return handler.<Map<String, Object>>streamSse(TestStreamController::endless);
        }
    }
}
