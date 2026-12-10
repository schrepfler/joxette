package com.joxette.management;

import com.joxette.index.IndexedFieldConfig;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * Spec 5.6: a rule list's optimistic version, the first 16 lower-case hex characters of SHA-256 over the UTF-8 canonical
 * JSON of the stored list (array in evaluation/display order; every key present, null for absent, keys in lexicographic
 * order, Jackson's default writer, no ordinals). Unlike the stamp it covers names. The format is fixed: golden vectors in
 * {@code RuleListVersionTest} pin it; a change would need a new prefix.
 *
 * <p>Callers must compute a version from the list as re-read from storage inside the same transaction (blank message
 * types stored as null, assigned ids, stored KEY expressions), never from the request body, or the version would not
 * match what a later read returns.
 */
public final class RuleListVersion {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private RuleListVersion() {}

    public static String entityMatchers(List<EntitySourceConfig.MatcherConfig> list) {
        return version(entityArray(list));
    }

    public static String canonicalEntityMatchers(List<EntitySourceConfig.MatcherConfig> list) {
        return JSON.writeValueAsString(entityArray(list));
    }

    public static String indexedFields(List<IndexedFieldConfig> list) {
        return version(fieldArray(list));
    }

    public static String canonicalIndexedFields(List<IndexedFieldConfig> list) {
        return JSON.writeValueAsString(fieldArray(list));
    }

    public static String taggingRules(List<TopicMatcherConfig> list) {
        return version(taggingArray(list));
    }

    public static String canonicalTaggingRules(List<TopicMatcherConfig> list) {
        return JSON.writeValueAsString(taggingArray(list));
    }

    private static ArrayNode taggingArray(List<TopicMatcherConfig> list) {
        ArrayNode array = JSON.createArrayNode();
        for (TopicMatcherConfig r : list) {
            ObjectNode o = array.addObject();
            putInt(o, "id", r.id());
            putText(o, "idExpression", r.idExpression());
            putText(o, "idSource", r.idSource() == null ? null : r.idSource().getValue());
            putText(o, "labelFrom", (r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom()).wire());
            putText(o, "messageType", r.messageType());
        }
        return array;
    }

    private static ArrayNode entityArray(List<EntitySourceConfig.MatcherConfig> list) {
        ArrayNode array = JSON.createArrayNode();
        for (EntitySourceConfig.MatcherConfig m : list) {
            ObjectNode o = array.addObject();   // keys in lexicographic order
            putInt(o, "id", m.id());
            putText(o, "idExpression", m.idExpression());
            putText(o, "idSource", m.idSource() == null ? null : m.idSource().getValue());
            putText(o, "messageType", m.messageType());
        }
        return array;
    }

    private static ArrayNode fieldArray(List<IndexedFieldConfig> list) {
        ArrayNode array = JSON.createArrayNode();
        for (IndexedFieldConfig f : list) {
            ObjectNode o = array.addObject();
            putText(o, "expression", f.expression());
            putText(o, "name", f.name());
            putText(o, "source", f.source() == null ? null : f.source().getValue());
            putText(o, "type", f.type() == null ? null : f.type().wire());
        }
        return array;
    }

    static void putInt(ObjectNode o, String key, Integer value) {
        if (value == null) o.putNull(key);
        else o.put(key, value.intValue());
    }

    static void putText(ObjectNode o, String key, String value) {
        if (value == null) o.putNull(key);
        else o.put(key, value);
    }

    static String version(ArrayNode canonical) {
        byte[] json = JSON.writeValueAsString(canonical).getBytes(StandardCharsets.UTF_8);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(json);
            return HexFormat.of().formatHex(digest).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    static ArrayNode newArray() {
        return JSON.createArrayNode();
    }
}
