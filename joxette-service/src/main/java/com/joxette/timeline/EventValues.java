package com.joxette.timeline;

import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * The Java mirror of {@link StreamSql}'s expressions, for records that arrive over the
 * follow bus and never pass through SQL. {@code EventValuesTest} checks parity with DuckDB.
 */
public final class EventValues {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * What a dimension reads from one record. {@code key} is already text (UTF-8 or base64).
     * {@code headers} holds (key, value) pairs exactly as stored in the {@code headers} column, so the
     * values are raw text, NOT the base64url form of {@code CassetteRecord.Header}. Duplicate keys
     * are allowed; the first wins, like {@code headers_get}. {@code entities} maps an entity type to
     * the first routed id of that type. {@code matched} maps an entity type to the id (as text) of the matcher that won
     * for it, from bus metadata whose stamp is in the session's S_T for the type (spec 8.8); empty otherwise, so matcher
     * dimensions read {@code (none)}, as history's NULL column.
     */
    public record Fields(String topic, int partition, String messageType, String key, byte[] value,
                         List<Map.Entry<String, String>> headers, Map<String, String> entities, Map<String, String> matched) {
        public Fields {
            entities = entities == null ? Map.of() : Map.copyOf(entities);
            matched = matched == null ? Map.of() : Map.copyOf(matched);
        }

        public Fields(String topic, int partition, String messageType, String key, byte[] value,
                      List<Map.Entry<String, String>> headers, Map<String, String> entities) {
            this(topic, partition, messageType, key, value, headers, entities, Map.of());
        }

        public Fields(String topic, int partition, String messageType, String key, byte[] value,
                      List<Map.Entry<String, String>> headers) {
            this(topic, partition, messageType, key, value, headers, Map.of(), Map.of());
        }
    }

    private EventValues() {}

    /** {@code COALESCE(CAST(<expr> AS VARCHAR), '(none)')}. */
    public static String value(StreamDimension d, Fields f) {
        String v = switch (d.kind()) {
            case TOPIC -> f.topic();
            case PARTITION -> Integer.toString(f.partition());
            case MESSAGE_TYPE -> f.messageType();
            case KEY -> f.key();
            case HEADER -> header(f.headers(), d.arg());
            case JSON -> jsonExtractString(f.value(), d.arg());
            case ENTITY -> f.entities().get(d.arg());
            case MATCHER -> f.matched().get(d.arg());
        };
        return v == null ? StreamLimits.NONE : v;
    }

    /** True when no hide filter matches and, for every key with only filters, one of its values matches (as in SQL). */
    public static boolean passes(List<StreamFilter> filters, Fields f) {
        for (StreamFilter filter : filters) {
            if (filter.mode() == StreamFilter.Mode.HIDE && value(filter.key(), f).equals(filter.value())) return false;
        }
        for (Map.Entry<StreamDimension, List<String>> only : StreamFilter.onlyByKey(filters).entrySet()) {
            if (!only.getValue().contains(value(only.getKey(), f))) return false;
        }
        return true;
    }

    /**
     * Null without dim chips; else whether the record misses any of them, as {@code StreamSql}'s {@code dimmed} column.
     * A chip that cannot be judged matches: a JSON chip on a value that is not JSON, and an entity chip of a type for
     * which {@code entityKnown} says no routing was read.
     */
    public static Boolean dimmed(List<StreamFilter> dims, Fields f, java.util.function.Predicate<String> entityKnown) {
        if (dims.isEmpty()) return null;
        String json = null;          // the value as validated JSON text, decoded and checked once for every JSON chip
        boolean jsonRead = false;
        for (StreamFilter d : dims) {
            String v;
            switch (d.key().kind()) {
                case JSON -> {
                    if (!jsonRead) {
                        String text = utf8OrNull(f.value());
                        json = text != null && validJson(text) ? text : null;
                        jsonRead = true;
                    }
                    if (json == null) continue;   // not JSON: cannot be judged, matches
                    String extracted = extractValid(json, d.key().arg());
                    v = extracted == null ? StreamLimits.NONE : extracted;
                }
                case ENTITY -> {
                    if (!entityKnown.test(d.key().arg())) continue;
                    v = value(d.key(), f);
                }
                default -> v = value(d.key(), f);
            }
            if (!v.equals(d.value())) return true;
        }
        return false;
    }

    /** {@code COALESCE(json_valid(TRY(decode(value))), FALSE)}. */
    public static boolean isJson(byte[] value) {
        String text = utf8OrNull(value);
        return text != null && validJson(text);
    }

    private static boolean validJson(String text) {
        try {
            return !MAPPER.readTree(text).isMissingNode();
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * {@code TRY(json_extract_string(TRY(decode(value)), path))} for the allowlisted path subset.
     * Matches DuckDB on invalid JSON (NULL), duplicate keys (first wins) and integers (raw token).
     * Known gap: floating-point numbers are printed with Java's {@code Double.toString}
     * ({@code 1.0E21}), DuckDB prints {@code 1e21}; objects and arrays are re-serialised by Jackson.
     */
    public static String jsonExtractString(byte[] value, String path) {
        String text = utf8OrNull(value);
        if (text == null || !validJson(text)) return null;   // validates the whole document
        return extractValid(text, path);
    }

    /** The text at {@code path} of a document {@link #validJson} accepted, or null. */
    private static String extractValid(String text, String path) {
        try (JsonParser p = MAPPER.createParser(text)) {
            p.nextToken();
            return extract(p, steps(path), 0);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** The parser sits on a value token; returns the text at the remaining steps or null. */
    private static String extract(JsonParser p, List<Object> steps, int i) {
        JsonToken t = p.currentToken();
        if (i == steps.size()) {
            return switch (t) {
                case VALUE_NULL -> null;
                case VALUE_STRING, VALUE_NUMBER_INT, VALUE_TRUE, VALUE_FALSE -> p.getString();
                case VALUE_NUMBER_FLOAT -> String.valueOf(p.getDoubleValue());
                default -> MAPPER.writeValueAsString(p.<JsonNode>readValueAsTree());
            };
        }
        Object step = steps.get(i);
        if (step instanceof Integer index && t == JsonToken.START_ARRAY) {
            for (int n = 0; p.nextToken() != JsonToken.END_ARRAY; n++) {
                if (n == index) return extract(p, steps, i + 1);
                p.skipChildren();
            }
        } else if (step instanceof String name && t == JsonToken.START_OBJECT) {
            while (p.nextToken() == JsonToken.PROPERTY_NAME) {
                String current = p.currentName();
                p.nextToken();
                if (current.equals(name)) return extract(p, steps, i + 1);
                p.skipChildren();
            }
        }
        return null;
    }

    /** {@code left(COALESCE(TRY(decode(value)), base64(value)), 256)}, counting code points. */
    public static String preview(byte[] value) {
        if (value == null) return null;
        String text = utf8OrNull(value);
        if (text == null) text = Base64.getEncoder().encodeToString(value);
        if (text.codePointCount(0, text.length()) <= StreamLimits.PREVIEW_CHARS) return text;
        return text.substring(0, text.offsetByCodePoints(0, StreamLimits.PREVIEW_CHARS));
    }

    /** {@code COALESCE(TRY(decode(key)), base64(key))}. */
    public static String keyText(byte[] key) {
        if (key == null) return null;
        String text = utf8OrNull(key);
        return text != null ? text : Base64.getEncoder().encodeToString(key);
    }

    private static String header(List<Map.Entry<String, String>> headers, String key) {
        if (headers == null) return null;
        for (Map.Entry<String, String> h : headers) {
            if (key.equals(h.getKey())) return h.getValue();
        }
        return null;
    }

    static String utf8OrNull(byte[] bytes) {
        if (bytes == null) return null;
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    /** "$.a.b[0]" → ["a", "b", 0]. The path already matched {@link StreamLimits#JSON_PATH}. */
    public static List<Object> steps(String path) {
        List<Object> steps = new ArrayList<>();
        int i = 1;
        while (i < path.length()) {
            char c = path.charAt(i);
            if (c == '.') {
                int end = i + 1;
                while (end < path.length() && path.charAt(end) != '.' && path.charAt(end) != '[') end++;
                steps.add(path.substring(i + 1, end));
                i = end;
            } else if (c == '[') {
                int end = path.indexOf(']', i);
                steps.add(Integer.parseInt(path.substring(i + 1, end)));
                i = end + 1;
            } else {
                throw new IllegalArgumentException("not an allowlisted JSON path: " + path);
            }
        }
        return steps;
    }
}
