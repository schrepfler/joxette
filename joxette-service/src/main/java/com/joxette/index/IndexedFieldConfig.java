package com.joxette.index;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.management.IdSource;
import io.swagger.v3.oas.annotations.media.Schema;

/** One indexed field of a topic: stored as {@code metadata.fields."<name>"} with the declared type (spec 5.5). */
@JsonInclude(JsonInclude.Include.NON_NULL)
@Schema(description = "An indexed field: a typed value copied from the message into metadata.fields")
public record IndexedFieldConfig(
        @Schema(description = "[a-z][a-zA-Z0-9_]{0,62}, unique per topic", example = "sportId") String name,
        @Schema(description = "value | header | key", example = "value") IdSource source,
        @Schema(description = "value: a $.a.b[0] path (depth <= 6); header: the header key; key: none", example = "$.fixture.sportId")
        String expression,
        @Schema(description = "string | long | double | boolean | timestamp", example = "long") IndexedFieldType type) {}
