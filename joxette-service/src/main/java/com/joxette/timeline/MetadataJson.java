package com.joxette.timeline;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;
import java.util.TreeMap;

/** Reads the parts of a stored or bus metadata document the timeline needs: stamp, entity ids and matcher ids. */
public final class MetadataJson {

    /** {@code matched}: entity type → the winning matcher's id as text, as {@code CAST(… AS VARCHAR)} reads it. */
    public record Parsed(String stamp, Map<String, String> entities, Map<String, String> matched) {
        /** Without matcher ids. */
        public Parsed(String stamp, Map<String, String> entities) {
            this(stamp, entities, Map.of());
        }
    }

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private MetadataJson() {}

    /** Entity type → id of a {@code metadata.entities} object (NULL members dropped), by type; empty for null or bad text. */
    public static Map<String, String> entities(String json) {
        if (json == null) return Map.of();
        try {
            return ids(JSON.readTree(json));
        } catch (JacksonException e) {
            return Map.of();
        }
    }

    /** {stamp, entities, matched} of a whole metadata document; null for null or bad text. */
    public static Parsed parse(String metadataJson) {
        if (metadataJson == null) return null;
        try {
            JsonNode root = JSON.readTree(metadataJson);
            if (root == null || !root.isObject()) return null;
            JsonNode stamp = root.get("stamp");
            return new Parsed(stamp == null || !stamp.isString() ? null : stamp.stringValue(), ids(root.get("entities")),
                    ids(root.get("matched")));
        } catch (JacksonException e) {
            return null;
        }
    }

    private static Map<String, String> ids(JsonNode entities) {
        Map<String, String> out = new TreeMap<>();
        if (entities == null || !entities.isObject()) return out;
        for (Map.Entry<String, JsonNode> e : entities.properties()) {
            if (e.getValue() != null && !e.getValue().isNull()) out.put(e.getKey(), e.getValue().asString());
        }
        return out;
    }
}
