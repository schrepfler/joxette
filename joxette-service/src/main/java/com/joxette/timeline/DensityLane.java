package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "One lane: one value of the lanesBy dimension")
public record DensityLane(
        @Schema(description = "Lane value; \"(none)\" when the dimension is NULL") String lane,
        @Schema(description = "Events in the window") long total,
        @Schema(description = "True when the request pinned this value") boolean pinned,
        @Schema(description = "Non-empty buckets in time order") List<DensityBucket> buckets) {
}
