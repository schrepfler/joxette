package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "JSON paths detected in recent values of a source, plus what the default grouping needs")
public record FieldsResponse(
        @Schema(description = "Sorted by present descending, then path; at most 200") List<FieldPath> paths,
        @Schema(description = "Entity types routed from the source topics; [type] for an entity type source; empty for an entity source") List<String> entityTypes,
        @Schema(description = "True when a sampled row has a message type") boolean messageTypes,
        @Schema(description = "Rows sampled") int sampled) {
    public FieldsResponse {
        paths = List.copyOf(paths);
        entityTypes = List.copyOf(entityTypes);
    }
}
