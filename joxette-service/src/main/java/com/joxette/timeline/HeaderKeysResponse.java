package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Header keys in a source's rows, for choosing a header as a lane or colour")
public record HeaderKeysResponse(
        @Schema(description = "By rows carrying the key descending, then key; at most the requested limit") List<HeaderKey> keys,
        @Schema(description = "Rows read: the newest-rows sample without q, every row of the window with q") long sampled) {
    public HeaderKeysResponse {
        keys = List.copyOf(keys);
    }
}
