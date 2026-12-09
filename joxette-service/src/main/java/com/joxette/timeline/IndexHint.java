package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

@JsonInclude(JsonInclude.Include.NON_NULL)
@Schema(description = "The indexed field that stores this path or header on every source topic")
public record IndexHint(
        @Schema(description = "Indexed field name (metadata.fields.<name>)", example = "status") String name,
        @Schema(description = "Declared type; absent for header keys", example = "string") String type,
        @Schema(description = "Whether reads substitute this field for the path or key (spec 8.1 types: string/long/boolean "
                + "values, string headers). Promise faster reads only when true.", example = "true") boolean substitutes) {}
