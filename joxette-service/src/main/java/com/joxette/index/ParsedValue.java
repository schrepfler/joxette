package com.joxette.index;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * A message value parsed lazily, at most once (spec 5.3). Strict: a duplicate key anywhere fails the parse (DuckDB and
 * Jackson may disagree on which duplicate wins); a value that is not UTF-8 JSON is {@link State#INVALID}, matching
 * {@code TRY(json_extract_string(TRY(decode(kafka_value)), …))}. Nesting uses Jackson's normal limits, so deep
 * documents still get indexed fields; {@link #maxDepth()} lets the entity-id shortcut skip documents deeper than
 * json-smart accepts. A document with an unpaired {@code \\uD800}–{@code \\uDFFF} escape is {@link State#INVALID}: Jackson
 * accepts it, DuckDB rejects the whole document ("no low surrogate in string"). Not thread-safe: one instance per
 * message.
 */
public final class ParsedValue {

    public enum State { ABSENT, INVALID, DUPLICATE_KEY, OK }

    private static final JsonMapper STRICT = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private static final JsonMapper LENIENT = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private final byte[] value;
    private State state;
    private JsonNode tree;
    private int parses;
    private int maxDepth = Integer.MIN_VALUE;

    public ParsedValue(byte[] value) {
        this.value = value;
    }

    public State state() {
        parse();
        return state;
    }

    /** The parsed document, or null unless {@link State#OK}. */
    public JsonNode tree() {
        parse();
        return state == State.OK ? tree : null;
    }

    /**
     * The deepest container nesting in the document: 0 for a scalar root, 1 for a flat object or array; -1 unless
     * {@link State#OK}. Computed on first call and cached.
     */
    public int maxDepth() {
        if (maxDepth == Integer.MIN_VALUE) {
            JsonNode root = tree();
            maxDepth = root == null ? -1 : depth(root);
        }
        return maxDepth;
    }

    private static int depth(JsonNode node) {
        if (!node.isContainer()) return 0;
        int deepest = 0;
        for (JsonNode child : node.values()) {
            deepest = Math.max(deepest, depth(child));
        }
        return deepest + 1;
    }

    /** How many times the value was parsed (0 or 1); tests use it to prove parse-once. */
    public int parseCount() {
        return parses;
    }

    private void parse() {
        if (state != null) return;
        if (value == null || value.length == 0) {
            state = State.ABSENT;
            return;
        }
        parses++;
        String text = strictUtf8(value);
        if (text == null || hasUnpairedSurrogateEscape(text)) {
            state = State.INVALID;
            return;
        }
        try {
            tree = STRICT.readTree(text);
            state = tree == null || tree.isMissingNode() ? State.INVALID : State.OK;
        } catch (JacksonException strict) {
            try {
                LENIENT.readTree(text);
                state = State.DUPLICATE_KEY;
            } catch (JacksonException lenient) {
                state = State.INVALID;
            }
        }
    }

    /**
     * True when a {@code \\u} escape names a surrogate that is not part of an escaped high + low pair. Cheap pre-scan
     * for {@code \\u[dD][89a-fA-F]}; the escape-aware walk runs only on a hit. Backslashes appear only inside strings
     * in JSON, so walking escapes from the start of the text is exact: {@code \\\\ud800} is an escaped backslash
     * followed by literal text. Invalid JSON that slips through is rejected by the parse anyway.
     */
    static boolean hasUnpairedSurrogateEscape(String text) {
        if (!mayHaveSurrogateEscape(text)) return false;
        int n = text.length();
        int i = 0;
        while (i < n) {
            if (text.charAt(i) != '\\') {
                i++;
                continue;
            }
            if (i + 1 >= n) return false;
            if (text.charAt(i + 1) != 'u') {
                i += 2;
                continue;
            }
            int unit = hex4(text, i + 2);
            if (unit < 0) return false;                       // malformed escape: the parse rejects it
            i += 6;
            if (unit >= 0xDC00 && unit <= 0xDFFF) return true;     // low without a preceding high
            if (unit >= 0xD800 && unit <= 0xDBFF) {
                if (i + 1 >= n || text.charAt(i) != '\\' || text.charAt(i + 1) != 'u') return true;
                int low = hex4(text, i + 2);
                if (low < 0xDC00 || low > 0xDFFF) return true;
                i += 6;
            }
        }
        return false;
    }

    private static boolean mayHaveSurrogateEscape(String text) {
        for (int i = text.indexOf("\\u"); i >= 0 && i + 3 < text.length(); i = text.indexOf("\\u", i + 1)) {
            char a = text.charAt(i + 2);
            char b = text.charAt(i + 3);
            if ((a == 'd' || a == 'D') && ((b >= '8' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F'))) {
                return true;
            }
        }
        return false;
    }

    /** The four hex digits at {@code from} as a UTF-16 unit, or -1. */
    private static int hex4(String text, int from) {
        if (from + 4 > text.length()) return -1;
        int v = 0;
        for (int k = from; k < from + 4; k++) {
            char c = text.charAt(k);
            int d = c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1;
            if (d < 0) return -1;
            v = v * 16 + d;
        }
        return v;
    }

    private static String strictUtf8(byte[] bytes) {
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
}
