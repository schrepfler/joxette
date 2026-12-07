package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Counts per (lane, colour, bucket) over [from, to)")
public record DensityResponse(
        @Schema(description = "Window start, floored to the step") Instant from,
        @Schema(description = "Window end, ceiled to the step") Instant to,
        @Schema(description = "Bucket width in seconds") long stepSeconds,
        @Schema(description = "The lanesBy dimension") String lanesBy,
        @Schema(description = "The colourBy dimension, or null") String colourBy,
        @Schema(description = "At most 50 lanes: pinned first, then by count") List<DensityLane> lanes,
        @Schema(description = "Everything else, or null when nothing was folded") OtherLane other,
        @Schema(description = "With an entity:<type> dimension: source-topic events in the window with no row for that type; else null")
        Long unattributed) {

    public DensityResponse(Instant from, Instant to, long stepSeconds, String lanesBy, String colourBy,
                           List<DensityLane> lanes, OtherLane other) {
        this(from, to, stepSeconds, lanesBy, colourBy, lanes, other, null);
    }
}
