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
 * plan's field order.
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

    public static IndexedMetadata of(TopicIndexPlan plan, Map<String, String> entities, Map<String, Long> matched,
                                     Map<String, Object> fields, Map<String, FieldIssue> issues) {
        ObjectNode root = JSON.createObjectNode();
        if (!plan.entities().isEmpty()) {
            ObjectNode e = root.putObject("entities");
            new TreeMap<>(entities).forEach(e::put);
            ObjectNode m = root.putObject("matched");
            new TreeMap<>(matched).forEach((type, id) -> m.put(type, id));
        }
        if (!plan.fields().isEmpty()) {
            ObjectNode f = root.putObject("fields");
            for (IndexedFieldConfig field : plan.fields()) {
                Object v = fields.get(field.name());
                switch (v) {
                    case null -> { }
                    case Long l -> f.put(field.name(), l);
                    case Double d -> f.put(field.name(), d);
                    case Boolean b -> f.put(field.name(), b);
                    case LocalDateTime t -> f.put(field.name(), FieldExtractor.TIMESTAMP_TEXT.format(t));
                    default -> f.put(field.name(), v.toString());
                }
            }
        }
        root.put("stamp", plan.stamp());
        // skipped in the plan's field order, so the same message always yields the same text
        Map<String, FieldIssue> ordered = new LinkedHashMap<>();
        for (IndexedFieldConfig field : plan.fields()) {
            FieldIssue issue = issues.get(field.name());
            if (issue != null) ordered.put(field.name(), issue);
        }
        if (!ordered.isEmpty()) {
            ArrayNode skipped = root.putArray("skipped");
            ordered.keySet().forEach(skipped::add);
        }
        return new IndexedMetadata(plan.stamp(), entities, matched, fields, ordered, JSON.writeValueAsString(root));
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
