package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "A page of events in time order")
public record StreamEventPage(
        @Schema(description = "At most 2000 events") List<StreamEvent> events,
        @Schema(description = "Pass back as cursor for the next page; null on the last page") String cursor,
        @Schema(description = "True when another page exists") boolean hasMore) {
}
