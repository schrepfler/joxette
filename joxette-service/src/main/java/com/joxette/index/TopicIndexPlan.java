package com.joxette.index;

import com.joxette.management.EntitySourceConfig;
import com.joxette.management.IdSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Everything the recorder needs to index one topic's messages (spec 5.1): the entity rules the router applies, the
 * indexed fields, the canonical config document, its stamp (spec 7) and the constant {@code from_json} schema.
 */
public record TopicIndexPlan(String topic, List<EntityRule> entities, List<IndexedFieldConfig> fields,
                             String canonicalConfig, String stamp, String schema) {

    /** Extraction-semantics version: bump when Java extraction or coercion changes a stored value (spec 7.1). */
    public static final int ALGO = 1;
    public static final Pattern FIELD_NAME = Pattern.compile("[a-z][a-zA-Z0-9_]{0,62}");
    public static final Pattern ENTITY_TYPE = Pattern.compile("[a-z][a-z0-9_]{0,63}");

    private static final JsonMapper JSON = JsonMapper.builder().build();

    /**
     * One entity type routed from the topic, with its matchers in ordinal order: sorted by {@code ordinal} when every
     * matcher has one (stored matchers always do), otherwise kept in list order (an unsaved preview candidate). Either
     * way, a matcher's position here is its ordinal under the stamp, so {@code matcherIds} positions equal ordinals.
     */
    public record EntityRule(String entityType, List<EntitySourceConfig.MatcherConfig> matchers) {
        public EntityRule {
            matchers = matchers.stream().allMatch(m -> m.ordinal() != null)
                    ? matchers.stream().sorted(Comparator.comparing(EntitySourceConfig.MatcherConfig::ordinal)).toList()
                    : List.copyOf(matchers);
        }
    }

    /**
     * A stamp's canonical config, as readers and validation need it. {@code matcherIds}: entity type → its matchers' ids
     * in ordinal order (a null entry is a matcher without an id); the position of an id is its ordinal under this stamp.
     */
    public record CanonicalConfig(int algo, String topic, Set<String> entityTypes, List<IndexedFieldConfig> fields,
                                  Map<String, List<Long>> matcherIds) {}

    public TopicIndexPlan {
        entities = List.copyOf(entities);
        fields = List.copyOf(fields);
    }

    public static TopicIndexPlan build(String topic, List<EntityRule> entities, List<IndexedFieldConfig> fields) {
        List<EntityRule> sorted = entities.stream().sorted(Comparator.comparing(EntityRule::entityType)).toList();
        for (EntityRule r : sorted) {
            if (!ENTITY_TYPE.matcher(r.entityType()).matches()) {
                throw new IllegalArgumentException("entity type not usable in SQL: " + r.entityType());
            }
        }
        // DuckDB rejects from_json schemas with duplicate keys, compared case-insensitively ("Duplicate keys in object
        // in JSON structure"): such a plan would fail every insert of the topic.
        for (int i = 1; i < sorted.size(); i++) {
            if (sorted.get(i).entityType().equals(sorted.get(i - 1).entityType())) {
                throw new IllegalArgumentException("entity type listed twice: " + sorted.get(i).entityType());
            }
        }
        Map<String, String> byFolded = new HashMap<>();
        for (IndexedFieldConfig f : fields) {
            if (f.name() == null || !FIELD_NAME.matcher(f.name()).matches()) {
                throw new IllegalArgumentException("indexed field name not usable in SQL: " + f.name());
            }
            String clash = byFolded.putIfAbsent(f.name().toLowerCase(Locale.ROOT), f.name());
            if (clash != null) {
                throw new IllegalArgumentException("indexed field names collide (case-insensitively): " + clash + ", " + f.name());
            }
        }
        String canonical = canonical(topic, sorted, fields);
        return new TopicIndexPlan(topic, sorted, fields, canonical, stamp(canonical), schema(sorted, fields));
    }

    public static TopicIndexPlan empty(String topic) {
        return build(topic, List.of(), List.of());
    }

    /** No entity rule and no field: rows of this topic keep NULL metadata. */
    public boolean isEmpty() {
        return entities.isEmpty() && fields.isEmpty();
    }

    /** Entity types + fields: the VARIANT members per row (capped by joxette.index.max-members). */
    public int members() {
        return entities.size() + fields.size();
    }

    public List<String> entityTypes() {
        return entities.stream().map(EntityRule::entityType).toList();
    }

    /** Spec 7.1: sorted keys, no whitespace; entities sorted by type, matchers in order, fields sorted by name. */
    static String canonical(String topic, List<EntityRule> sortedEntities, List<IndexedFieldConfig> fields) {
        ObjectNode root = JSON.createObjectNode();
        root.put("algo", ALGO);
        ArrayNode entities = root.putArray("entities");
        for (EntityRule r : sortedEntities) {
            ObjectNode e = entities.addObject();
            ArrayNode matchers = e.putArray("matchers");
            for (EntitySourceConfig.MatcherConfig m : r.matchers()) {
                ObjectNode mo = matchers.addObject();
                if (m.idSource() == IdSource.KEY || m.idExpression() == null) mo.putNull("expression");
                else mo.put("expression", m.idExpression());
                // metadata.matched stores the id, so the stamp pins it (spec 7.1); the label (name) is not hashed
                if (m.id() == null) mo.putNull("id");
                else mo.put("id", m.id().longValue());
                mo.put("source", m.idSource().getValue());
            }
            e.put("type", r.entityType());
        }
        ArrayNode fieldArray = root.putArray("fields");
        for (IndexedFieldConfig f : fields.stream().sorted(Comparator.comparing(IndexedFieldConfig::name)).toList()) {
            ObjectNode fo = fieldArray.addObject();
            if (f.source() == IdSource.KEY || f.expression() == null) fo.putNull("expression");
            else fo.put("expression", f.expression());
            fo.put("name", f.name());
            fo.put("source", f.source().getValue());
            fo.put("type", f.type().wire());
        }
        root.put("topic", topic);
        return JSON.writeValueAsString(root);
    }

    /** First 8 bytes of SHA-256 over the canonical document, as 16 lower-case hex characters. */
    static String stamp(String canonical) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(Arrays.copyOf(digest, 8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /** The batch's constant from_json schema: validated names and fixed type keywords only, safe to inline. */
    static String schema(List<EntityRule> sortedEntities, List<IndexedFieldConfig> fields) {
        StringBuilder sb = new StringBuilder("{");
        if (!sortedEntities.isEmpty()) {
            sb.append("\"entities\":{");
            for (int i = 0; i < sortedEntities.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(sortedEntities.get(i).entityType()).append("\":\"VARCHAR\"");
            }
            sb.append("},\"matched\":{");
            for (int i = 0; i < sortedEntities.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(sortedEntities.get(i).entityType()).append("\":\"BIGINT\"");
            }
            sb.append("},");
        }
        if (!fields.isEmpty()) {
            List<IndexedFieldConfig> byName = fields.stream().sorted(Comparator.comparing(IndexedFieldConfig::name)).toList();
            sb.append("\"fields\":{");
            for (int i = 0; i < byName.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(byName.get(i).name()).append("\":\"").append(byName.get(i).type().sqlType()).append('"');
            }
            sb.append("},");
        }
        return sb.append("\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}").toString();
    }

    /** A registry row is not request input: an unknown type there is corruption, not a 400. */
    private static IndexedFieldType storedFieldType(String wire) {
        try {
            return IndexedFieldType.fromWire(wire);
        } catch (RuntimeException e) {
            throw new IllegalStateException("corrupt canonical config: unknown field type '" + wire + "'", e);
        }
    }

    /** Reads a stored canonical document; {@code entityTypes} is sorted and unmodifiable. */
    public static CanonicalConfig parseCanonical(String json) {
        JsonNode root = JSON.readTree(json);
        SortedSet<String> types = new TreeSet<>();
        Map<String, List<Long>> matcherIds = new LinkedHashMap<>();
        JsonNode entities = root.get("entities");
        for (int i = 0; entities != null && i < entities.size(); i++) {
            String type = entities.get(i).get("type").stringValue();
            types.add(type);
            List<Long> ids = new ArrayList<>();
            JsonNode matchers = entities.get(i).get("matchers");
            for (int j = 0; matchers != null && j < matchers.size(); j++) {
                JsonNode id = matchers.get(j).get("id");
                ids.add(id == null || id.isNull() ? null : id.longValue());
            }
            matcherIds.put(type, Collections.unmodifiableList(ids));
        }
        List<IndexedFieldConfig> fields = new ArrayList<>();
        JsonNode fieldArray = root.get("fields");
        for (int i = 0; fieldArray != null && i < fieldArray.size(); i++) {
            JsonNode f = fieldArray.get(i);
            JsonNode expression = f.get("expression");
            fields.add(new IndexedFieldConfig(f.get("name").stringValue(), IdSource.fromValue(f.get("source").stringValue()),
                    expression == null || expression.isNull() ? null : expression.stringValue(),
                    storedFieldType(f.get("type").stringValue())));
        }
        return new CanonicalConfig(root.get("algo").intValue(), root.get("topic").stringValue(), Collections.unmodifiableSortedSet(types),
                List.copyOf(fields), Collections.unmodifiableMap(matcherIds));
    }
}
