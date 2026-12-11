package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/**
 * A streaming response (SSE / NDJSON) was ended by the server before the stream
 * finished: the configured stream timeout ({@code joxette.replay.stream-timeout})
 * elapsed, or the server is shutting down. Only ever rendered as a terminal
 * streaming frame, never as a response status. The records already delivered are
 * valid; the client resumes from the last one it received.
 */
public class StreamInterruptedException extends JoxetteException {

    public StreamInterruptedException() {
        super(HttpStatus.SERVICE_UNAVAILABLE, ErrorTypes.STREAM_INTERRUPTED, "Stream Interrupted",
                "The server ended the stream before it finished (stream timeout or shutdown). "
                        + "Records already received are valid; resume from the last one.",
                ErrorCodes.STREAM_INTERRUPTED);
    }
}
