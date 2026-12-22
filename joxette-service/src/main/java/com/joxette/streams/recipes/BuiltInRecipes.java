package com.joxette.streams.recipes;

import java.util.List;

/**
 * Read-only recipes shipped in code, each appended to a query as it is. They name no entity type, event or field.
 */
public final class BuiltInRecipes {

    private BuiltInRecipes() {}

    private static SolRecipe of(String id, String name, String template, String... appliesTo) {
        return new SolRecipe(id, name, template, List.of(appliesTo), SolRecipe.placeholders(template), true, null, null);
    }

    public static final List<SolRecipe> ALL = List.of(
            of("builtin-keep-where", "Keep only entities where…",
                    "filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}", "tag"),
            of("builtin-start-at", "Start at this step",
                    "replace before({{target:tag}}) with null", "tag"),
            of("builtin-stop-after", "Stop after this step",
                    "replace after({{target:tag}}) with null", "tag"),
            of("builtin-duration", "Keep only slow or fast matches…",
                    "filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}", "tag"),
            of("builtin-remove-repeats", "Remove repeats of this event",
                    "collapse {{event:event}}", "chip"));

    public static java.util.Optional<SolRecipe> find(String id) {
        return ALL.stream().filter(r -> r.id().equals(id)).findFirst();
    }
}
