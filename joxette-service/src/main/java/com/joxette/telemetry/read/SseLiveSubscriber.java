package com.joxette.telemetry.read;

import com.joxette.api.sse.SseEventWriter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Map;

/** Flow stream: writes {@link LiveEvent}s as named SSE events; heartbeats are SSE comments. Never blocks. */
final class SseLiveSubscriber implements LiveSubscriber {

    private final SseEventWriter writer;
    private final ObjectMapper json;

    SseLiveSubscriber(SseEventWriter writer, ObjectMapper json) {
        this.writer = writer;
        this.json = json;
    }

    @Override
    public void send(LiveEvent event) throws IOException {
        switch (event) {
            case LiveEvent.Bucket b -> throw new IllegalStateException("buckets go through MultiplexedStream");
            case LiveEvent.Flow f -> writer.event("flow", json.writeValueAsString(f.graph()));
            case LiveEvent.Unavailable u ->
                    writer.event("unavailable", json.writeValueAsString(Map.of("detail", u.detail() == null ? "" : u.detail())));
            case LiveEvent.Available a -> writer.event("available", "{}");
            case LiveEvent.Heartbeat h -> writer.comment("heartbeat");
        }
    }

    @Override
    public void close() {
        writer.close();
    }
}
