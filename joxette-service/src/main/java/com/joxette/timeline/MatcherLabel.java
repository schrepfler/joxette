package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.index.IndexCompatibility;
import io.swagger.v3.oas.annotations.media.Schema;

/** One value of a {@code matcher:<type>} dimension and how to show it (spec 8.8). */
@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(name = "TimelineMatcherLabel", description = "One value of a matcher:<type> dimension and how to show it")
public record MatcherLabel(
        @Schema(description = "The matcher's stable id: the dimension's value") long id,
        @Schema(description = "The matcher's current name (its label); null when unnamed or deleted") String name,
        @Schema(description = "0-based position in the newest config stamp that lists it (the stamp the recorder writes "
                + "today first, else the most recently registered one)") int ordinal,
        @Schema(description = "What to show: the name, or #<ordinal + 1> without one", example = "marketSet shape") String label) {

    /** {@code label} = the name, or {@code #<ordinal + 1>} for an unnamed or deleted matcher. */
    public static MatcherLabel of(IndexCompatibility.MatcherName m) {
        return new MatcherLabel(m.id(), m.name(), m.ordinal(), m.name() != null ? m.name() : "#" + (m.ordinal() + 1));
    }
}
