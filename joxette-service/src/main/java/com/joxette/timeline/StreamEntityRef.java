package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "The entity an event is routed to")
public record StreamEntityRef(@Schema(description = "Entity type") String type,
                              @Schema(description = "Entity id") String id) {
}
