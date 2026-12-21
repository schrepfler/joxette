package com.joxette.streams.recipes;

import java.util.List;

/**
 * Read-only recipes shipped in code. "Remove consecutive repeats" is deliberately absent: SOL has no
 * back-references to express it. The split-on-gap template splits before each event whose {@code dt} exceeds
 * the gap. Its condition indexes the tag ({@code Event[0].dt}): an index-less {@code Event.dt} is a list, and a list
 * in a condition is never true.
 */
public final class BuiltInRecipes {

    private BuiltInRecipes() {}

    private static SolRecipe of(String id, String name, String template, String... appliesTo) {
        return new SolRecipe(id, name, template, List.of(appliesTo), SolRecipe.placeholders(template), true, null, null);
    }

    public static final List<SolRecipe> ALL = List.of(
            of("builtin-cap-pauses", "Cap long pauses",
                    "set {{target:tag}}.pace = least({{target:tag}}.dt, {{cap:duration}})", "tag", "gap", "prefix", "suffix"),
            of("builtin-fixed-wait", "Fixed wait",
                    "set {{target:tag}}.pace = {{wait:duration}}", "tag", "gap", "prefix", "suffix"),
            of("builtin-remove-events", "Remove events",
                    "replace {{target:tag}} with null", "tag", "gap", "prefix", "suffix"),
            of("builtin-split-on-gap", "Split on a gap",
                    "match split Event() if Event[0].dt > {{gap:duration}}", "row"));

    public static java.util.Optional<SolRecipe> find(String id) {
        return ALL.stream().filter(r -> r.id().equals(id)).findFirst();
    }
}
