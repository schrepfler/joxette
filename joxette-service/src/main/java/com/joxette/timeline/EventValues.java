package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * The Java mirror of {@link StreamSql}'s expressions, for records that arrive over the
 * follow bus and never pass through SQL. {@code EventValuesTest} checks parity with DuckDB.
 */
public final class EventValues {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** What a dimension reads from one record. {@code key} is already text (UTF-8 or base64). */
    public record Fields(String topic, int partition, String messageType, String key, byte[] value,
                         List<CassetteRecord.Header> headers) {}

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
        };
        return v == null ? StreamLimits.NONE : v;
    }

    /** True when no hide filter matches. */
    public static boolean passes(List<StreamFilter> hide, Fields f) {
        for (StreamFilter filter : hide) {
            if (filter.mode() == StreamFilter.Mode.HIDE && value(filter.key(), f).equals(filter.value())) return false;
        }
        return true;
    }

    /** {@code TRY(json_extract_string(TRY(decode(value)), path))} for the allowlisted path subset. */
    public static String jsonExtractString(byte[] value, String path) {
        String text = utf8OrNull(value);
        if (text == null) return null;
        JsonNode node;
        try {
            node = MAPPER.readTree(text);
        } catch (RuntimeException e) {
            return null;
        }
        for (Object step : steps(path)) {
            if (node == null) return null;
            if (step instanceof Integer index) {
                node = node.isArray() ? node.get(index) : null;
            } else {
                node = node.isObject() ? node.get((String) step) : null;
            }
        }
        if (node == null || node.isNull() || node.isMissingNode()) return null;
        if (node.isTextual()) return node.textValue();
        if (node.isValueNode()) return node.asText();
        return MAPPER.writeValueAsString(node);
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

    private static String header(List<CassetteRecord.Header> headers, String key) {
        if (headers == null) return null;
        for (CassetteRecord.Header h : headers) {
            if (key.equals(h.key())) return h.value();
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
    static List<Object> steps(String path) {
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
