package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "The recorded time span of a source: its first and last Kafka timestamps; both null when it has no rows")
public record StreamRange(
        @Schema(description = "Earliest kafka_timestamp, or null when the source has no rows") Instant from,
        @Schema(description = "Latest kafka_timestamp, or null when the source has no rows") Instant to) {}
