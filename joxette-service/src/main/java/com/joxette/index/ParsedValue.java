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
 * {@code TRY(json_extract_string(TRY(decode(kafka_value)), …))}. Not thread-safe: one instance per message.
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
        if (text == null) {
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
