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
        @Schema(description = "Up to 5 example values; (none) for null") List<String> sampleValues,
        @Schema(description = "The indexed field for this path, when every source topic indexes it; absent otherwise")
        @JsonInclude(JsonInclude.Include.NON_NULL) IndexHint indexed) {
    public FieldPath {
        sampleValues = List.copyOf(sampleValues);
    }

    public FieldPath(String path, double present, int distinct, List<String> sampleValues) {
        this(path, present, distinct, sampleValues, null);
    }

    public FieldPath withIndexed(IndexHint hint) {
        return new FieldPath(path, present, distinct, sampleValues, hint);
    }
}
