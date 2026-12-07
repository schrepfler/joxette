package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "One recorded event, as listed by /timeline/events and pushed by /timeline/follow")
public record StreamEvent(
        @Schema(description = "Source topic") String topic,
        @Schema(description = "Kafka partition") int partition,
        @Schema(description = "Kafka offset") long offset,
        @Schema(description = "Kafka (producer) timestamp") Instant timestamp,
        @Schema(description = "When Joxette recorded it") Instant recordedAt,
        @Schema(description = "Key as UTF-8, or base64 when not UTF-8") String key,
        @Schema(description = "Message type, or null") String messageType,
        @Schema(description = "Its lanesBy value") String lane,
        @Schema(description = "Its colourBy value, or null without colourBy") String colour,
        @Schema(description = "Routed entity, or null") StreamEntityRef entity,
        @Schema(description = "First 256 characters of the value (UTF-8, else base64)") String preview,
        @JsonInclude(JsonInclude.Include.NON_NULL)
        @Schema(description = "Present only when the request carried dim chips: true when the full record misses any of them "
                + "(the same values as the filters; a JSON chip on a value that is not JSON counts as a match)",
                requiredMode = Schema.RequiredMode.NOT_REQUIRED, nullable = false)
        Boolean dimmed) {

    /** An event of a request without dim chips. */
    public StreamEvent(String topic, int partition, long offset, Instant timestamp, Instant recordedAt, String key,
                       String messageType, String lane, String colour, StreamEntityRef entity, String preview) {
        this(topic, partition, offset, timestamp, recordedAt, key, messageType, lane, colour, entity, preview, null);
    }
}
