package com.sol.parser;

import com.sol.engine.SolEngine;
import com.sol.engine.SolResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.Map;
import java.util.stream.Stream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolParamsTest {

    private static final String CAP =
            "param cap = 2s\nmatch A(a) >> B(b)\nset B.pace = least(B.dt, $cap)";

    private static SolResult runBound(String query, Map<String, ?> overrides) {
        return SolEngine.execute(SolParser.parseProgram(query).bind(overrides), events("a@0 b@60"));
    }

    @Test
    void defaultIsUsed() {
        assertEquals(s(2), runBound(CAP, Map.of()).sequence().get(1).dim("pace"));
    }

    static Stream<Arguments> overrideIsUsed() {
        return Stream.of(
                Arguments.of("500ms", Duration.ofMillis(500)),
                Arguments.of(Duration.ofSeconds(1), s(1)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void overrideIsUsed(Object override, Duration expected) {
        assertEquals(expected, runBound(CAP, Map.of("cap", override)).sequence().get(1).dim("pace"));
    }

    @Test
    void parseAppliesDefaults() {
        String q = "param min = 2\nmatch A(a)+\nfilter length(A) >= $min";
        assertEquals(2, run(q, events("a@0 a@1")).sequence().size());
        assertEquals(0, run(q, events("a@0")).sequence().size());
    }

    @Test
    void negativeDefault() {
        var p = SolParser.parseProgram("param x = -5\nmatch A(a)");
        assertEquals(new SolProgram.ParamDecl("x", -5L), p.params().getFirst());
    }

    static Stream<Arguments> parseErrors() {
        return Stream.of(
                Arguments.of("match A(a)\nset A.pace = $nope", "unknown parameter $nope"),
                Arguments.of("param x = 1\nparam x = 2\nmatch A(a)", "duplicate parameter x"),
                Arguments.of("match A(a)\nparam x = 1", "param must come before the first operation"),
                Arguments.of("param x = A.ts\nmatch A(a)", "param x needs a literal default"));
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource
    void parseErrors(String query, String fragment) {
        var ex = assertThrows(SolParseException.class, () -> SolParser.parseProgram(query));
        assertTrue(ex.getMessage().contains(fragment), ex.getMessage());
    }

    static Stream<Arguments> bindErrors() {
        return Stream.of(
                Arguments.of("2s", "x", 5, "expects duration"),
                Arguments.of("3", "x", "x", "expects integer"),
                Arguments.of("true", "x", "yes", "expects boolean"),
                Arguments.of("1", "y", 1, "unknown parameter y"));
    }

    @ParameterizedTest(name = "{3}")
    @MethodSource
    void bindErrors(String declared, String name, Object override, String fragment) {
        SolProgram p = SolParser.parseProgram("param x = " + declared + "\nmatch A(a)");
        var ex = assertThrows(SolParamException.class, () -> p.bind(Map.of(name, override)));
        assertTrue(ex.getMessage().contains(fragment), ex.getMessage());
        assertEquals(name, ex.name());
        assertEquals(p.params(), ex.declared());
    }

    static Stream<Arguments> widening() {
        return Stream.of(
                Arguments.of("3", 5, 5L),
                Arguments.of("1.5", 2, 2.0));
    }

    @ParameterizedTest(name = "{0} <- {1}")
    @MethodSource
    void widening(String declared, Object override, Object expected) {
        SolResult r = SolEngine.execute(
                SolParser.parseProgram("param x = " + declared + "\nmatch A(a)\nset out = $x")
                        .bind(Map.of("x", override)), events("a@0"));
        assertEquals(expected, r.sequence().dim("out"));
    }

    @Test
    void unboundRefIsRecorded() {
        SolResult r = SolEngine.execute(SolParser.parseProgram(CAP).operations(), events("a@0 b@60"));
        assertTrue(nullReasons(r).contains("unbound parameter $cap"), nullReasons(r).toString());
    }
}
