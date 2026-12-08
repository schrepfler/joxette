package com.joxette.index;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * One message's index (spec 3): entity type → routed id, entity type → id of the matcher that won, field name → typed
 * value, the plan's stamp and the fields that are not faithful copies. {@code json} is the text bound to
 * {@code from_json(?, plan.schema())::VARIANT}: members of the declared types (matcher ids as JSON integers, BIGINT in the
 * schema), absent members omitted ({@code from_json} reads them as NULL), {@code skipped} only when non-empty and in the
 * plan's field order. Names outside the plan are dropped.
 */
public record IndexedMetadata(String stamp, Map<String, String> entities, Map<String, Long> matched,
                              Map<String, Object> fields, Map<String, FieldIssue> issues, String json) {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    public IndexedMetadata {
        entities = Collections.unmodifiableMap(new TreeMap<>(entities));
        matched = Collections.unmodifiableMap(new TreeMap<>(matched));
        fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
        issues = Collections.unmodifiableMap(new LinkedHashMap<>(issues));
    }

    /** Without matcher ids (callers that index no entity matchers, and tests). */
    public static IndexedMetadata of(TopicIndexPlan plan, Map<String, String> entities, Map<String, Object> fields,
                                     Map<String, FieldIssue> issues) {
        return of(plan, entities, Map.of(), fields, issues);
    }

    /**
     * Keeps only the plan's entity types and field names, so the accessors and {@code json} always agree.
     *
     * @throws IllegalArgumentException when {@code matched} names a type whose {@code entities} id is absent (spec 3:
     *                                  {@code matched} is NULL exactly when {@code entities} is)
     */
    public static IndexedMetadata of(TopicIndexPlan plan, Map<String, String> entities, Map<String, Long> matched,
                                     Map<String, Object> fields, Map<String, FieldIssue> issues) {
        Map<String, String> planEntities = new TreeMap<>();
        Map<String, Long> planMatched = new TreeMap<>();
        for (String type : plan.entityTypes()) {
            String id = entities.get(type);
            Long matcher = matched.get(type);
            if (matcher != null && id == null) {
                throw new IllegalArgumentException("matched id " + matcher + " for entity type " + type + " without an entity id");
            }
            if (id != null) planEntities.put(type, id);
            if (matcher != null) planMatched.put(type, matcher);
        }
        Map<String, Object> planFields = new LinkedHashMap<>();
        Map<String, FieldIssue> planIssues = new LinkedHashMap<>();   // plan order: the same message, the same text
        for (IndexedFieldConfig field : plan.fields()) {
            Object v = fields.get(field.name());
            if (v != null) planFields.put(field.name(), v);
            FieldIssue issue = issues.get(field.name());
            if (issue != null) planIssues.put(field.name(), issue);
        }

        ObjectNode root = JSON.createObjectNode();
        if (!plan.entities().isEmpty()) {
            ObjectNode e = root.putObject("entities");
            planEntities.forEach(e::put);
            ObjectNode m = root.putObject("matched");
            planMatched.forEach((type, id) -> m.put(type, id));
        }
        if (!plan.fields().isEmpty()) {
            ObjectNode f = root.putObject("fields");
            planFields.forEach((name, v) -> {
                switch (v) {
                    case Long l -> f.put(name, l);
                    case Double d -> f.put(name, d);
                    case Boolean b -> f.put(name, b);
                    case LocalDateTime t -> f.put(name, FieldExtractor.TIMESTAMP_TEXT.format(t));
                    default -> f.put(name, v.toString());
                }
            });
        }
        root.put("stamp", plan.stamp());
        if (!planIssues.isEmpty()) {
            ArrayNode skipped = root.putArray("skipped");
            planIssues.keySet().forEach(skipped::add);
        }
        return new IndexedMetadata(plan.stamp(), planEntities, planMatched, planFields, planIssues, JSON.writeValueAsString(root));
    }

    public List<String> skipped() {
        return new ArrayList<>(issues.keySet());
    }

    /** True when some field is in {@code skipped}: meter outcome {@code partial}. */
    public boolean partial() {
        return !issues.isEmpty();
    }

    /** The field values for a JSON response: timestamps as their stored text. */
    public Map<String, Object> jsonFields() {
        Map<String, Object> out = new LinkedHashMap<>();
        fields.forEach((k, v) -> out.put(k, v instanceof LocalDateTime t ? FieldExtractor.TIMESTAMP_TEXT.format(t) : v));
        return out;
    }
}
