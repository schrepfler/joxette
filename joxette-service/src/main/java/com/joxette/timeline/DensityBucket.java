package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.Map;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Event count in one bucket of one lane; buckets with no events are omitted")
public record DensityBucket(
        @Schema(description = "Bucket start, epoch milliseconds, aligned to stepSeconds since the epoch") long t,
        @Schema(description = "Events in the bucket") long count,
        @Schema(description = "Count per colourBy value; empty when colourBy is absent") Map<String, Long> byColour) {
}
