package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(name = "TimelineHeaderKey", description = "A header key seen in the rows read")
public record HeaderKey(
        @Schema(description = "The header key") String key,
        @Schema(description = "Share of the rows read that carry the key (0-1); a key repeated in one row counts once") double present,
        @Schema(description = "Distinct values of the key among the rows read, every occurrence counted, capped at 1000") int distinct,
        @Schema(description = "Up to 5 distinct values, sorted; values over 128 characters count toward distinct but are not listed")
        List<String> sampleValues,
        @Schema(description = "The indexed field for this key, when every source topic indexes it; absent otherwise")
        @JsonInclude(JsonInclude.Include.NON_NULL) IndexHint indexed) {
    public HeaderKey {
        sampleValues = List.copyOf(sampleValues);
    }

    public HeaderKey(String key, double present, int distinct, List<String> sampleValues) {
        this(key, present, distinct, sampleValues, null);
    }

    public HeaderKey withIndexed(IndexHint hint) {
        return new HeaderKey(key, present, distinct, sampleValues, hint);
    }
}
