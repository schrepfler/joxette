package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;

/** The {@code lane-status} SSE payload: whether a topic's recorder is running. */
@Schema(description = "Recorder state of one topic, sent as event: lane-status")
public record LaneStatus(
        @Schema(description = "Topic name") String topic,
        @Schema(description = "recording | paused | removed") State state) {

    public enum State {
        @JsonProperty("recording") RECORDING,
        @JsonProperty("paused") PAUSED,
        @JsonProperty("removed") REMOVED
    }
}
