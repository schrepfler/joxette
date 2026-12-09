package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/** {@code GET /timeline/matchers}: names for the ids of a {@code matcher:<type>} dimension (spec 8.8). */
@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Names for the values of a matcher:<type> dimension")
public record MatchersResponse(
        @Schema(description = "The entity type") String type,
        @Schema(description = "Every matcher id the source topics' metadata-index stamps record for the type, the "
                + "recorder's current stamp first, then newest stamp first; empty when index reads are off") List<MatcherLabel> matchers) {
    public MatchersResponse {
        matchers = List.copyOf(matchers);
    }
}
