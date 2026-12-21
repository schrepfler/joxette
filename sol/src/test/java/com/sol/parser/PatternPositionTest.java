package com.sol.parser;

import com.sol.engine.SolOperation;
import com.sol.engine.SolOperation.MatchOp;
import com.sol.engine.SolOperation.PatternElement;
import com.sol.engine.SolOperation.SourceRange;
import com.sol.expr.Expr;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class PatternPositionTest {

    static Stream<Arguments> ranges() {
        return Stream.of(
                Arguments.of("match A(a) >> * >> B(b)+ if A.x = 1", List.of("A(a)", "*", "B(b)+")),
                Arguments.of("// note\nmatch start >> A(a) >> end", List.of("start", "A(a)", "end")),
                Arguments.of("match  Tag( x | y ){2,3}", List.of("Tag( x | y ){2,3}")),
                Arguments.of("\n  match A(a) >> B(b)", List.of("A(a)", "B(b)")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void ranges(String query, List<String> expected) {
        MatchOp m = (MatchOp) SolParser.parse(query).getFirst();
        List<String> texts = m.pattern().stream().map(PatternElement::range)
                .map(r -> query.substring(r.start(), r.end())).toList();
        assertEquals(expected, texts);
    }

    @Test
    void quotedStringsKeepCommentsAndSpaces() {
        List<SolOperation> ops = SolParser.parse("match A(a)\nfilter SEQ.x = 'a  //b'");
        var filter = (SolOperation.FilterOp) ops.get(1);
        var eq = (Expr.BinaryOp) filter.condition();
        assertEquals(new Expr.Literal("a  //b"), eq.right());
    }

    @Test
    void elementsBuiltWithoutARangeHaveNone() {
        var e = new PatternElement("A", List.of("a"), List.of(), SolOperation.Quantifier.ONE, null);
        assertNull(e.range());
        assertEquals(new SourceRange(1, 2), new SourceRange(1, 2));
    }
}
