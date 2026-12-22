package com.joxette.streams.recipes;

import com.joxette.api.error.ValidationException;
import com.sol.parser.SolParser;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A reusable SOL snippet with typed {@code {{name:type}}} placeholders (double braces, because SOL
 * already uses {@code {n,m}} for quantifiers). Built-ins ({@link BuiltInRecipes}) live in code;
 * user recipes in the plain-DuckDB {@code sol_recipes} table.
 */
public record SolRecipe(String id, String name, String template, List<String> appliesTo,
                        List<Placeholder> placeholders, boolean builtIn, Instant createdAt, Instant updatedAt) {

    public record Placeholder(String name, String type) {}

    public static final Set<String> APPLIES_TO = Set.of("chip", "tag", "gap", "prefix", "suffix", "row", "run");

    /** Sample text substituted for each placeholder type when validating a template. */
    static final Map<String, String> SAMPLES = Map.of(
            "tag", "X", "event", "x", "field", "f", "operator", "=", "value", "'v'",
            "duration", "1s", "number", "1", "string", "'s'");

    private static final Pattern PLACEHOLDER = Pattern.compile("\\{\\{\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*:\\s*([A-Za-z]+)\\s*}}");

    /** Placeholders in template order, de-duplicated by name (types are not checked here). */
    public static List<Placeholder> placeholders(String template) {
        Map<String, Placeholder> found = new LinkedHashMap<>();
        Matcher m = PLACEHOLDER.matcher(template);
        while (m.find()) found.putIfAbsent(m.group(1), new Placeholder(m.group(1), m.group(2)));
        return new ArrayList<>(found.values());
    }

    /**
     * Checks {@code appliesTo} and the placeholder types, then substitutes samples and parses the
     * result with {@link SolParser#parseProgram}.
     *
     * @throws ValidationException        unknown placeholder type, malformed placeholder, name used with two
     *                                    types, or unknown / empty {@code appliesTo}
     * @throws com.sol.parser.SolParseException the substituted text does not parse (rendered as
     *         {@code 400 ERR_SOL_PARSE}; its position is relative to the substituted text, not the template)
     */
    public static void validate(String template, List<String> appliesTo) {
        if (template == null || template.isBlank()) throw ValidationException.field("template", "must not be blank");
        if (appliesTo == null || appliesTo.isEmpty()) throw ValidationException.field("appliesTo", "must not be empty");
        for (String a : appliesTo) {
            if (!APPLIES_TO.contains(a)) {
                throw ValidationException.field("appliesTo", "unknown value '" + a + "', expected one of " + APPLIES_TO.stream().sorted().toList());
            }
        }
        Map<String, String> types = new LinkedHashMap<>();
        for (Placeholder p : placeholders(template)) {
            if (!SAMPLES.containsKey(p.type())) {
                throw ValidationException.field("template", "unknown placeholder type '" + p.type() + "' for '" + p.name() + "', expected one of tag, event, field, operator, value, duration, number, string");
            }
        }
        Matcher m = PLACEHOLDER.matcher(template);
        while (m.find()) {
            String prev = types.putIfAbsent(m.group(1), m.group(2));
            if (prev != null && !prev.equals(m.group(2))) {
                throw ValidationException.field("template", "placeholder '" + m.group(1) + "' is used with two types: " + prev + " and " + m.group(2));
            }
        }
        String substituted = PLACEHOLDER.matcher(template).replaceAll(r -> Matcher.quoteReplacement(SAMPLES.get(r.group(2))));
        if (substituted.contains("{{") || substituted.contains("}}")) {
            throw ValidationException.field("template", "malformed placeholder, expected {{name:type}}");
        }
        SolParser.parseProgram(substituted);
    }
}
