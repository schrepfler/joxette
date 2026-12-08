package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ValidationException;
import com.joxette.management.IdSource;
import com.joxette.timeline.EventValues;
import com.joxette.timeline.StreamLimits;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Spec 6.2: syntax and caps (400), type stability and cross-topic type consistency (409). */
public final class IndexValidation {

    public static final int MAX_PATH_DEPTH = 6;

    /** The topic doesn't take part in build()'s checks; only the canonical document carries it. */
    private static final String CANDIDATE_TOPIC = "candidate";

    /**
     * @param current           the topic's fields now
     * @param historicalConfigs canonical configs of the topic's registered stamps (a name keeps its first type forever)
     * @param entityTypes       entity types the topic feeds (they count as members)
     * @param siblingFields     fields of the other topics feeding those entity types (they share entity tables)
     */
    public record Context(List<IndexedFieldConfig> current, List<String> historicalConfigs, Set<String> entityTypes,
                          Map<String, List<IndexedFieldConfig>> siblingFields, int maxFieldsPerTopic, int maxMembers) {}

    private IndexValidation() {}

    public static void validate(List<IndexedFieldConfig> fields, Context ctx) {
        if (fields.size() > ctx.maxFieldsPerTopic()) {
            throw ValidationException.field("fields", "at most " + ctx.maxFieldsPerTopic() + " indexed fields per topic");
        }
        if (fields.size() + ctx.entityTypes().size() > ctx.maxMembers()) {
            throw ValidationException.field("fields", "entity types + fields may not exceed " + ctx.maxMembers()
                    + " (this topic feeds " + ctx.entityTypes().size() + " entity type(s))");
        }
        Map<String, String> names = new HashMap<>();
        for (IndexedFieldConfig f : fields) {
            if (f == null) throw ValidationException.field("fields", "must not contain null entries");
            if (f.name() == null || !TopicIndexPlan.FIELD_NAME.matcher(f.name()).matches()) {
                throw ValidationException.field("name", "must match " + TopicIndexPlan.FIELD_NAME.pattern() + " (got '" + f.name() + "')");
            }
            // the stored metadata is a from_json object: DuckDB compares its keys case-insensitively (TopicIndexPlan.build)
            String clash = names.putIfAbsent(f.name().toLowerCase(Locale.ROOT), f.name());
            if (clash != null) {
                throw ValidationException.field("name", clash.equals(f.name()) ? "duplicate field name '" + f.name() + "'"
                        : "field names '" + clash + "' and '" + f.name() + "' collide (names are compared case-insensitively)");
            }
            if (f.source() == null) throw ValidationException.field("source", "is required (value, header or key)");
            if (f.type() == null) throw ValidationException.field("type", "is required");
            String expression = f.expression();
            switch (f.source()) {
                case VALUE -> {
                    if (expression == null || !StreamLimits.JSON_PATH.matcher(expression).matches()
                            || EventValues.steps(expression).size() > MAX_PATH_DEPTH) {
                        throw ValidationException.field("expression", "must be a $.a.b[0] path with at most " + MAX_PATH_DEPTH
                                + " steps; filters, wildcards and .. are not supported (got '" + expression + "')");
                    }
                }
                case HEADER -> {
                    if (expression == null || !StreamLimits.HEADER_KEY.matcher(expression).matches()) {
                        throw ValidationException.field("expression", "must be a header key matching "
                                + StreamLimits.HEADER_KEY.pattern() + " (got '" + expression + "')");
                    }
                }
                case KEY -> {
                    if (expression != null && !expression.isEmpty()) {
                        throw ValidationException.field("expression", "must be empty for source key");
                    }
                }
            }
        }
        checkPlan(fields, ctx);
        // keyed case-insensitively, like the in-list collision rule: sportId and sportid are one member to DuckDB
        Map<String, IndexedFieldType> declared = new HashMap<>();
        for (IndexedFieldConfig f : ctx.current()) declared.put(f.name().toLowerCase(Locale.ROOT), f.type());
        for (String config : ctx.historicalConfigs()) {
            for (IndexedFieldConfig f : TopicIndexPlan.parseCanonical(config).fields()) declared.putIfAbsent(f.name().toLowerCase(Locale.ROOT), f.type());
        }
        for (IndexedFieldConfig f : fields) {
            IndexedFieldType before = declared.get(f.name().toLowerCase(Locale.ROOT));
            if (before != null && before != f.type()) {
                throw new ConflictException("Field '" + f.name() + "' was declared " + before.wire()
                        + "; its type can't change (it would poison the field's stats in merged files). Use a new name (names compare case-insensitively).");
            }
            for (Map.Entry<String, List<IndexedFieldConfig>> sibling : ctx.siblingFields().entrySet()) {
                for (IndexedFieldConfig other : sibling.getValue()) {
                    if (other.name().equalsIgnoreCase(f.name()) && other.type() != f.type()) {
                        throw new ConflictException("Field '" + f.name() + "' is " + other.type().wire()
                                + " (as '" + other.name() + "') on topic '"
                                + sibling.getKey() + "', which feeds the same entity table; declare it with the same type");
                    }
                }
            }
        }
    }

    /**
     * The final authority: builds the candidate plan exactly as {@code MessageRouter.reload()} will, so the API never
     * accepts a list the router would then refuse. A field-only failure is the request's fault (400); one that appears
     * only with the topic's entity types (an entity type the index can't name) is a conflict with existing config (409).
     */
    private static void checkPlan(List<IndexedFieldConfig> fields, Context ctx) {
        try {
            TopicIndexPlan.build(CANDIDATE_TOPIC, List.of(), fields);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("fields", e.getMessage());
        }
        if (fields.isEmpty()) return;   // removing every field is always allowed
        try {
            TopicIndexPlan.build(CANDIDATE_TOPIC,
                    ctx.entityTypes().stream().map(t -> new TopicIndexPlan.EntityRule(t, List.of())).toList(), fields);
        } catch (IllegalArgumentException e) {
            throw new ConflictException("The topic's entity routing can't be indexed (" + e.getMessage()
                    + "); fix the entity type before declaring indexed fields");
        }
    }
}
