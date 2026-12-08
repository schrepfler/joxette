package com.joxette.index;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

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
                Arguments.of("400 nested objects", utf8(depth(400, "{\"a\":", "}")), ParsedValue.State.OK),
                Arguments.of("401 nested objects", utf8(depth(401, "{\"a\":", "}")), ParsedValue.State.INVALID),
                Arguments.of("400 nested arrays", utf8(depth(400, "[", "]")), ParsedValue.State.OK),
                Arguments.of("401 nested arrays", utf8(depth(401, "[", "]")), ParsedValue.State.INVALID),
                Arguments.of("401 nested, duplicate key inside", utf8("{\"d\":1,\"d\":2,\"n\":" + depth(400, "[", "]") + "}"),
                        ParsedValue.State.INVALID));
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
