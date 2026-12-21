package com.sol.expr;

import com.sol.engine.SolEngine;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.parser.SolParser;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** {@code is_nan(v)} and {@code is_inf(v)}: numbers, case-insensitive strings, arrays element-wise. */
class ExpressionNanInfTest {

    /** Runs {@code set out = <expr>} on one event {@code a} whose dim {@code v} holds {@code value}. */
    private static Object out(String expr, Object value) {
        Map<String, Object> dims = new HashMap<>();
        dims.put("v", value);
        Sequence seq = new Sequence("s", List.of(new Event("a", Instant.EPOCH, dims)));
        return SolEngine.execute(SolParser.parse("match A(a)\nset out = " + expr), seq).sequence().dim("out");
    }

    static Stream<Arguments> scalars() {
        return Stream.of(
                Arguments.of("is_nan(A[0].v)", Double.NaN, true),
                Arguments.of("is_nan(A[0].v)", Float.NaN, true),
                Arguments.of("is_nan(A[0].v)", 1.5, false),
                Arguments.of("is_nan(A[0].v)", 3L, false),
                Arguments.of("is_nan(A[0].v)", Double.POSITIVE_INFINITY, false),
                Arguments.of("is_nan(A[0].v)", "NaN", true),
                Arguments.of("is_nan(A[0].v)", "nan", true),
                Arguments.of("is_nan(A[0].v)", " -NAN ", true),
                Arguments.of("is_nan(A[0].v)", "banana", false),
                Arguments.of("is_nan(A[0].v)", true, false),
                Arguments.of("is_inf(A[0].v)", Double.POSITIVE_INFINITY, true),
                Arguments.of("is_inf(A[0].v)", Double.NEGATIVE_INFINITY, true),
                Arguments.of("is_inf(A[0].v)", Double.NaN, false),
                Arguments.of("is_inf(A[0].v)", 1e308, false),
                Arguments.of("is_inf(A[0].v)", "Infinity", true),
                Arguments.of("is_inf(A[0].v)", "-inf", true),
                Arguments.of("is_inf(A[0].v)", "+INFINITY", true),
                Arguments.of("is_inf(A[0].v)", "info", false),
                Arguments.of("is_inf(A[0].v)", "nan", false));
    }

    @ParameterizedTest(name = "{0} with v={1} → {2}")
    @MethodSource
    void scalars(String expr, Object value, Object expected) {
        assertEquals(expected, out(expr, value));
    }

    static Stream<Arguments> nullsAndArrays() {
        return Stream.of(
                Arguments.of("is_nan(A[0].v)", null, null),
                Arguments.of("is_inf(A[0].v)", null, null),
                Arguments.of("is_nan(A[0].v)", new ArrayList<>(Arrays.asList(Double.NaN, 1.0, null, "NaN")),
                        Arrays.asList(true, false, null, true)),
                Arguments.of("is_inf(A[0].v)", new ArrayList<>(Arrays.asList(Double.NEGATIVE_INFINITY, 2L)),
                        List.of(true, false)));
    }

    @ParameterizedTest(name = "{0} with v={1} → {2}")
    @MethodSource
    void nullsAndArrays(String expr, Object value, Object expected) {
        assertEquals(expected, out(expr, value));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void filtersOnNan(String query, int expectedSequences) {
        Map<String, Object> nan = new HashMap<>(Map.of("score", Double.NaN));
        Map<String, Object> fine = new HashMap<>(Map.of("score", 2.0));
        Sequence seq = new Sequence("s", List.of(
                new Event("a", Instant.EPOCH, nan), new Event("a", Instant.EPOCH.plusSeconds(1), fine)));
        var result = SolEngine.execute(SolParser.parse(query), seq);
        assertEquals(expectedSequences, result.sequence().events().isEmpty() ? 0 : 1);
    }

    static Stream<Arguments> filtersOnNan() {
        return Stream.of(
                Arguments.of("match A(a)+\nfilter true in is_nan(A.score)", 1),
                Arguments.of("match A(a)+\nfilter true in is_inf(A.score)", 0));
    }
}
