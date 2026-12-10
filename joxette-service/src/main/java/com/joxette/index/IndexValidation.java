package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicConfig;
import com.joxette.timeline.EventValues;
import com.joxette.timeline.StreamLimits;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
        for (int i = 0; i < fields.size(); i++) {
            IndexedFieldConfig f = fields.get(i);
            if (f == null) throw ValidationException.field("fields", "must not contain null entries");
            try {
                validateOne(f, names);
            } catch (ValidationException e) {
                throw ValidationException.at("fields[" + i + "]." + e.errors().getFirst().get("field"), e);
            }
        }
        checkPlan(fields, ctx);
        List<Conflict> conflicts = conflicts(fields, ctx);
        if (!conflicts.isEmpty()) throw new ConflictException(conflicts.getFirst().reason());
    }

    private static void validateOne(IndexedFieldConfig f, Map<String, String> names) {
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

    /** One type-stability or sibling-type problem: a 409 on a write, a warning in a preview. */
    public record Conflict(String field, String reason) {}

    /**
     * The 409 conditions of {@link #validate} that don't depend on the list's syntax, all of them, in list order: a name
     * redeclared with another type (on this topic now or in its stamp history) and a name whose type differs from a
     * sibling topic's. Names compare case-insensitively.
     */
    public static List<Conflict> conflicts(List<IndexedFieldConfig> fields, Context ctx) {
        List<Conflict> out = new ArrayList<>();
        // keyed case-insensitively, like the in-list collision rule: sportId and sportid are one member to DuckDB
        Map<String, IndexedFieldType> declared = new HashMap<>();
        for (IndexedFieldConfig f : ctx.current()) declared.put(f.name().toLowerCase(Locale.ROOT), f.type());
        for (String config : ctx.historicalConfigs()) {
            for (IndexedFieldConfig f : TopicIndexPlan.parseCanonical(config).fields()) declared.putIfAbsent(f.name().toLowerCase(Locale.ROOT), f.type());
        }
        for (IndexedFieldConfig f : fields) {
            IndexedFieldType before = declared.get(f.name().toLowerCase(Locale.ROOT));
            if (before != null && before != f.type()) {
                out.add(new Conflict(f.name(), "Field '" + f.name() + "' was declared " + before.wire()
                        + "; its type can't change (it would poison the field's stats in merged files). Use a new name (names compare case-insensitively)."));
            }
            for (Map.Entry<String, List<IndexedFieldConfig>> sibling : ctx.siblingFields().entrySet()) {
                for (IndexedFieldConfig other : sibling.getValue()) {
                    if (other.name().equalsIgnoreCase(f.name()) && other.type() != f.type()) {
                        out.add(new Conflict(f.name(), "Field '" + f.name() + "' is " + other.type().wire()
                                + " (as '" + other.name() + "') on topic '"
                                + sibling.getKey() + "', which feeds the same entity table; declare it with the same type"));
                    }
                }
            }
        }
        return out;
    }

    /**
     * The context a field write validates against: the topic's current fields, its stamp history, the entity types it
     * feeds (when its mode writes entity rows) and the fields of their sibling topics that write the same entity tables.
     */
    public static Context context(String topic, ConfigRepository config, IndexConfigRepository index,
                                  JoxetteProperties properties) throws SQLException {
        List<String> history = index.listStamps(topic).stream().map(IndexConfigRepository.StampRow::config).toList();
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        Set<String> types = new LinkedHashSet<>();
        Map<String, List<IndexedFieldConfig>> siblings = new LinkedHashMap<>();
        if (tc.mode().writesEntities()) {
            for (EntityTypeConfig etc : config.listEntityTypes()) {
                List<EntitySourceConfig> sources = config.listSources(etc.entityType());
                if (sources.stream().noneMatch(s -> s.topic().equals(topic))) continue;
                types.add(etc.entityType());
                for (EntitySourceConfig s : sources) {
                    // only siblings that actually write this entity table share its field types
                    if (!s.topic().equals(topic) && !siblings.containsKey(s.topic())
                            && config.findTopic(s.topic()).map(t -> t.mode().writesEntities()).orElse(false)) {
                        siblings.put(s.topic(), index.listFields(s.topic()));
                    }
                }
            }
        }
        return new Context(index.listFields(topic), history, types, siblings,
                properties.getIndex().getMaxFieldsPerTopic(), properties.getIndex().getMaxMembers());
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
