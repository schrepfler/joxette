package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Every lane value beyond the 50 returned lanes, folded together")
public record OtherLane(
        @Schema(description = "Events in the folded lanes") long total,
        @Schema(description = "Number of distinct folded lane values") long values,
        @Schema(description = "Non-empty buckets in time order") List<DensityBucket> buckets) {
}
