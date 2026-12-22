package com.sol.engine;

import com.sol.parser.SolParser;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SolFieldRefsTest {

    static Stream<Arguments> cases() {
        return Stream.of(
                Arguments.of("match a >> b", Set.of(), false),
                Arguments.of("match A(a) >> B(b) if A.amount > 5", Set.of("amount"), false),
                Arguments.of("match A(a)*\nfilter any(SEQ.status = 'x')", Set.of("status"), false),
                Arguments.of("match A(a)\nset A.pace = least(A.dt, 2s)", Set.of("pace", "dt"), false),
                Arguments.of("match A(a)\nreplace A with X(x)\nset X.y = A[0].z", Set.of("y", "z"), false),
                Arguments.of("match A(a) if count(A) > 2", Set.of(), false),
                Arguments.of("match A(a) if A[0] != null", Set.of(), false),
                Arguments.of("match S(a)+ >> b if duration(S[-1], b) > 60s", Set.of(), false),
                Arguments.of("match split A(a) if A.k = 1", Set.of("k"), false),
                Arguments.of("match split A(a)\ncombine total = max(A.m)", Set.of("m"), false),
                Arguments.of("match A(a) if A.s in (A.t)", Set.of("s", "t"), false),
                Arguments.of("match A(a) if A.v between A.lo and A.hi", Set.of("v", "lo", "hi"), false),
                Arguments.of("match A(a) if if(A.c, A.p, A.q) > 1", Set.of("c", "p", "q"), false),
                Arguments.of("match A(a) if max(abs(A.n), 2) > 1", Set.of("n"), false),
                Arguments.of("match A(a)+\nset A[1:3].x = 1", Set.of("x"), false),
                Arguments.of("match A(a)\nset total = 1", Set.of(), false),
                Arguments.of("match A(a) if A[0].address.city = 'X'", Set.of("address"), false),
                Arguments.of("match A(a)\nfilter max(SEQ.items[0].price.amount) > 1", Set.of("items"), false),
                Arguments.of("match A(a) if A.ix_sportId = 1", Set.of("ix_sportId"), false));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void listsReferencedDims(String query, Set<String> dims, boolean whole) {
        var refs = SolFieldRefs.of(SolParser.parse(query));
        assertEquals(dims, refs.dims());
        assertEquals(whole, refs.wholeEvents());
    }
}
