package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "The most frequent values of one dimension")
public record ValuesResponse(
        @Schema(description = "By count descending, then value; at most the requested limit") List<ValueCount> values) {
    public ValuesResponse {
        values = List.copyOf(values);
    }
}
