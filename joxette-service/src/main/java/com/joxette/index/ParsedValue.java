package com.joxette.index;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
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
 * {@code TRY(json_extract_string(TRY(decode(kafka_value)), …))}. A document nested deeper than
 * {@link #MAX_NESTING_DEPTH} levels is also {@link State#INVALID} — json-smart, which today's entity-id extraction uses,
 * rejects it, so it never gets indexed fields either. Not thread-safe: one instance per message.
 */
public final class ParsedValue {

    public enum State { ABSENT, INVALID, DUPLICATE_KEY, OK }

    /**
     * Container nesting levels json-smart 2.6.1 accepts (verified: 400 nested objects or arrays parse, 401 are rejected
     * as a malicious payload). Jackson's own default is 500; matching json-smart keeps the shared parse's verdict equal
     * to the legacy extraction's.
     */
    public static final int MAX_NESTING_DEPTH = 400;

    private static final JsonMapper STRICT = JsonMapper.builder(factory())
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private static final JsonMapper LENIENT = JsonMapper.builder(factory())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private static JsonFactory factory() {
        return JsonFactory.builder()
                .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(MAX_NESTING_DEPTH).build())
                .build();
    }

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
