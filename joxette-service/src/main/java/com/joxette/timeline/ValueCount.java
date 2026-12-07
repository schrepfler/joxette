package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(name = "TimelineValueCount", description = "One value of a dimension and how many events carry it")
public record ValueCount(
        @Schema(description = "The value; \"(none)\" for events without one") String value,
        @Schema(description = "Events in the window with this value") long count) {
}
