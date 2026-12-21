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
                Arguments.of("match A(a) if A[0] != null", Set.of(), true),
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
