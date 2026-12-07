package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "A JSON path detected in sampled values")
public record FieldPath(
        @Schema(description = "Path in the $.a.b[0] subset") String path,
        @Schema(description = "Fraction of sampled rows that have the path (0-1)") double present,
        @Schema(description = "Distinct values in the sample, capped at 1000; at most 50 makes a good lane") int distinct,
        @Schema(description = "Up to 5 example values; (none) for null") List<String> sampleValues) {
    public FieldPath {
        sampleValues = List.copyOf(sampleValues);
    }
}
