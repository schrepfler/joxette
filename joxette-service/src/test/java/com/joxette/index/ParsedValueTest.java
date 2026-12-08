package com.joxette.index;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class ParsedValueTest {

    static Stream<Arguments> values() {
        return Stream.of(
                Arguments.of("null bytes", null, ParsedValue.State.ABSENT),
                Arguments.of("empty", new byte[0], ParsedValue.State.ABSENT),
                Arguments.of("object", utf8("{\"a\":1}"), ParsedValue.State.OK),
                Arguments.of("scalar", utf8("5"), ParsedValue.State.OK),
                Arguments.of("duplicate key", utf8("{\"a\":1,\"a\":2}"), ParsedValue.State.DUPLICATE_KEY),
                Arguments.of("nested duplicate", utf8("{\"o\":{\"b\":1,\"b\":1}}"), ParsedValue.State.DUPLICATE_KEY),
                Arguments.of("trailing garbage", utf8("{\"a\":1} x"), ParsedValue.State.INVALID),
                Arguments.of("not json", utf8("hello"), ParsedValue.State.INVALID),
                Arguments.of("not utf-8", new byte[]{(byte) 0xC3, (byte) 0x28}, ParsedValue.State.INVALID),
                // DuckDB rejects the whole document on an unpaired surrogate escape ("no low surrogate in string")
                Arguments.of("lone high surrogate", utf8("{\"a\":\"\\ud800\"}"), ParsedValue.State.INVALID),
                Arguments.of("lone low surrogate", utf8("{\"a\":\"\\uDC00\"}"), ParsedValue.State.INVALID),
                Arguments.of("high then non-surrogate", utf8("{\"a\":\"\\ud800\\u0041\"}"), ParsedValue.State.INVALID),
                Arguments.of("two highs", utf8("{\"a\":\"\\ud83d\\ud83d\"}"), ParsedValue.State.INVALID),
                Arguments.of("high at end of string", utf8("{\"a\":\"x\\uD83D\",\"b\":\"\\ude00\"}"), ParsedValue.State.INVALID),
                Arguments.of("lone surrogate beats duplicate key", utf8("{\"a\":1,\"a\":\"\\ud800\"}"), ParsedValue.State.INVALID),
                Arguments.of("paired surrogates", utf8("{\"a\":\"\\ud83d\\ude00\"}"), ParsedValue.State.OK),
                Arguments.of("escaped backslash before ud800", utf8("{\"a\":\"\\\\ud800\"}"), ParsedValue.State.OK),
                Arguments.of("escaped backslash then lone escape", utf8("{\"a\":\"\\\\\\ud800\"}"), ParsedValue.State.INVALID),
                // Indexed fields keep Jackson's normal limits: depth only gates the entity-id shortcut.
                Arguments.of("401 nested objects", utf8(depth(401, "{\"a\":", "}")), ParsedValue.State.OK),
                Arguments.of("450 nested arrays", utf8(depth(450, "[", "]")), ParsedValue.State.OK),
                Arguments.of("450 nested, duplicate key inside", utf8("{\"d\":1,\"d\":2,\"n\":" + depth(449, "[", "]") + "}"),
                        ParsedValue.State.DUPLICATE_KEY));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', value = {
            "5                         | 0",
            "null                      | 0",
            "{}                        | 1",
            "{\"a\":1}               | 1",
            "{\"a\":[1,{\"b\":[]}]} | 4",
            "[[1],[[2]]]               | 3"})
    void maxDepth_countsNestedContainers(String json, int expected) {
        assertThat(new ParsedValue(utf8(json)).maxDepth()).isEqualTo(expected);
    }

    @ParameterizedTest(name = "{0} levels")
    @ValueSource(ints = {1, 399, 400, 401, 450})
    void maxDepth_atTheShortcutBoundary(int levels) {
        ParsedValue objects = new ParsedValue(utf8(depth(levels, "{\"a\":", "}")));
        ParsedValue arrays = new ParsedValue(utf8(depth(levels, "[", "]")));

        assertThat(objects.state()).isEqualTo(ParsedValue.State.OK);
        assertThat(objects.maxDepth()).isEqualTo(levels);
        assertThat(arrays.maxDepth()).isEqualTo(levels);
        assertThat(objects.parseCount()).isEqualTo(1);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("notOk")
    void maxDepth_isMinusOneWithoutATree(String name, byte[] bytes) {
        assertThat(new ParsedValue(bytes).maxDepth()).isEqualTo(-1);
    }

    static Stream<Arguments> notOk() {
        return Stream.of(Arguments.of("absent", null), Arguments.of("invalid", utf8("nope")),
                Arguments.of("duplicate", utf8("{\"a\":1,\"a\":2}")));
    }

    static String depth(int levels, String open, String close) {
        return open.repeat(levels) + "1" + close.repeat(levels);
    }

    @ParameterizedTest(name = "{0} -> {2}")
    @MethodSource("values")
    void classifiesTheValue_andParsesAtMostOnce(String name, byte[] bytes, ParsedValue.State expected) {
        ParsedValue parsed = new ParsedValue(bytes);

        assertThat(parsed.state()).isEqualTo(expected);
        assertThat(parsed.tree() != null).isEqualTo(expected == ParsedValue.State.OK);
        parsed.state();
        parsed.tree();
        assertThat(parsed.parseCount()).isEqualTo(expected == ParsedValue.State.ABSENT ? 0 : 1);
    }

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
