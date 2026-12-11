package com.joxette.replay;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * How an NDJSON stream classifies its early end once its {@link StreamCancellation}
 * deadline has passed: a client that is gone gets no frame (and no timeout WARN), a
 * stream that is still connected gets the timeout frame.
 */
class SseReplayHandlerNdjsonCancellationTest {

    private final SseReplayHandler handler = new SseReplayHandler(new ObjectMapper());

    @AfterEach
    void unbind() {
        StreamingResponseContext.unbind();
    }

    /** A cancellation whose 1 ms deadline has already passed. */
    private static StreamCancellation expired() {
        StreamCancellation cancellation = StreamCancellation.start(1);
        await().atMost(1, TimeUnit.SECONDS).until(cancellation::timedOut);
        return cancellation;
    }

    private static String render(StreamingResponseBody body) throws IOException {
        var bos = new ByteArrayOutputStream();
        body.writeTo(bos);
        return bos.toString(StandardCharsets.UTF_8);
    }

    @Test
    void containerErrorAfterTheDeadlineIsADisconnectNotATimeout() throws Exception {
        StreamCancellation cancellation = expired();
        cancellation.cancel(StreamCancellation.Reason.CONTAINER_ERROR);
        StreamingResponseContext.bind(null, cancellation);

        String out = render(handler.<String>streamNdjson(sink -> sink.accept("one")));

        assertThat(out).isEmpty();
    }

    /**
     * Spring interrupts the task before it reports the container error, so the stream can
     * stop with {@code StreamInterruptedException.interrupted()} just before the error is
     * recorded; it is still a disconnect.
     */
    @Test
    void interruptFollowedByContainerErrorIsADisconnect() throws Exception {
        StreamCancellation cancellation = StreamCancellation.start(0);
        StreamingResponseContext.bind(null, cancellation);

        String out = render(handler.<String>streamNdjson(sink -> {
            cancellation.cancel(StreamCancellation.Reason.CONTAINER_ERROR);
            throw com.joxette.api.error.StreamInterruptedException.interrupted();
        }));

        assertThat(out).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"Broken pipe", "Connection reset by peer"})
    void disconnectAfterTheDeadlineBeforeTheContainerTimeoutGetsNoFrame(String message) throws Exception {
        StreamingResponseContext.bind(null, expired()); // deadline passed, container timeout not fired

        String out = render(handler.<String>streamNdjson(sink -> {
            throw new UncheckedIOException(new IOException(message));
        }));

        assertThat(out).isEmpty();
    }

    @Test
    void stillConnectedAfterTheDeadlineGetsTheTimeoutFrame() throws Exception {
        StreamingResponseContext.bind(null, expired());

        String out = render(handler.<String>streamNdjson(sink -> sink.accept("one")));

        assertThat(out.lines().toList()).singleElement().satisfies(line -> {
            Map<?, ?> frame = new ObjectMapper().readValue(line, Map.class);
            assertThat(frame.get("_error").toString()).contains("ERR_STREAM_INTERRUPTED")
                    .contains("joxette.replay.stream-timeout");
        });
    }
}
