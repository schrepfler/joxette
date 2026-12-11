package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/**
 * A streaming response (NDJSON) was ended by the server before the stream finished:
 * the configured stream timeout ({@code joxette.replay.stream-timeout}) elapsed, or
 * the streaming thread was interrupted. Only ever rendered as a terminal streaming
 * frame, never as a response status. The records already delivered are valid; the
 * client resumes from the last one it received.
 *
 * <p>The frame is best effort: a stream blocked in a single long call (e.g. a DuckDB
 * page query) more than 5 s past the timeout is completed without it.
 */
public class StreamInterruptedException extends JoxetteException {

    private static final String RESUME = " Records already received are valid; resume from the last one.";

    private StreamInterruptedException(String detail) {
        super(HttpStatus.SERVICE_UNAVAILABLE, ErrorTypes.STREAM_INTERRUPTED, "Stream Interrupted",
                detail, ErrorCodes.STREAM_INTERRUPTED);
    }

    /** The stream ran longer than {@code joxette.replay.stream-timeout}. */
    public static StreamInterruptedException timeout() {
        return new StreamInterruptedException(
                "The stream reached the server's stream timeout (joxette.replay.stream-timeout) before it finished."
                        + RESUME);
    }

    /** The streaming thread was interrupted for another reason. */
    public static StreamInterruptedException interrupted() {
        return new StreamInterruptedException(
                "The server interrupted the stream before it finished." + RESUME);
    }
}
