package com.sol.parser;

import com.sol.engine.SolEngine;
import com.sol.engine.SolOperation.MatchOp;
import com.sol.engine.SolOperation.PatternElement;
import com.sol.engine.SolOperation.SetOp;
import com.sol.expr.Expr;
import com.sol.model.Event;
import com.sol.model.Sequence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QuotedNamesTest {

    @ParameterizedTest(name = "{0} on {1} -> {2}")
    @CsvSource(delimiter = ';', quoteCharacter = '"', value = {
            "match A('orders.events') ; orders.events ; true",
            "match A('orders.events') ; orders ; false",
            "match 'orders.events' >> * ; orders.events ; true",
            "match ('orders.events')+ ; orders.events ; true",
            "match A('x.y' | b) ; x.y ; true",
            "match A('x.y' | b) ; b ; true",
            "match A('x.y' | b) ; c ; false",
            "match A(^'x.y') ; x.y ; false",
            "match A(^'x.y') ; b ; true",
            "match A('O''Brien') ; O'Brien ; true",
            "match A('end') ; end ; true",
            "match A('end') ; x ; false",
            "match 'end' ; end ; true",
            "match 'end' ; x ; false"})
    void quotedNamesMatchEvents(String query, String event, boolean expected) {
        Sequence seq = new Sequence("s", List.of(new Event(event, Instant.EPOCH)));
        var result = SolEngine.execute(SolParser.parse(query + "\nfilter MATCHED"), seq);
        assertEquals(expected ? 1 : 0, result.sequence().size());
    }

    @ParameterizedTest(name = "replace with {0}, match {1} -> {2}")
    @CsvSource(delimiter = ';', quoteCharacter = '"', value = {
            "B('x.y') ; C('x.y') ; x.y",
            "('x.y') ; C('x.y') ; x.y",
            "B('O''Brien') ; C('O''Brien') ; O'Brien",
            "('O''Brien') ; C('O''Brien') ; O'Brien",
            "B('@x') ; C('@x') ; @x",
            "('@x') ; C('@x') ; @x",
            // unquoted forms are unchanged: a new event, and a copy of tag A
            "B(b) ; C(b) ; b",
            "B(@A) ; C(a) ; a"})
    void replacedEventsAreFoundByTheirQuotedName(String replacement, String pattern, String name) {
        Sequence seq = new Sequence("s", List.of(new Event("a", Instant.EPOCH)));
        var result = SolEngine.execute(SolParser.parse(
                "match A(a)\nreplace A with " + replacement + "\nmatch " + pattern + "\nfilter MATCHED"), seq);
        assertEquals(List.of(name), result.sequence().events().stream().map(Event::name).toList());
    }

    @Test
    void namesAreStoredWithoutQuotes() {
        MatchOp m = (MatchOp) SolParser.parse("match A('x.y' | b) >> (^'O''Brien') >> 'end'").getFirst();
        assertEquals(List.of("x.y", "b"), m.pattern().get(0).eventNames());
        assertEquals(List.of("O'Brien"), m.pattern().get(1).excluded());
        assertEquals(List.of("end"), m.pattern().get(2).eventNames());
        assertNull(m.pattern().get(2).anchor());
    }

    @Test
    void elementRangesIncludeTheQuotes() {
        String query = "match A('x.y' | b)+ >> 'O''Brien'? >> end";
        MatchOp m = (MatchOp) SolParser.parse(query).getFirst();
        assertEquals(List.of("A('x.y' | b)+", "'O''Brien'?", "end"), m.pattern().stream()
                .map(PatternElement::range).map(r -> query.substring(r.start(), r.end())).toList());
    }

    static Stream<Arguments> textLiterals() {
        return Stream.of(
                Arguments.of("'O''Brien'", "O'Brien"),
                Arguments.of("''", ""),
                Arguments.of("''''", "'"),
                Arguments.of("'''a'''", "'a'"),
                Arguments.of("'a  //b'", "a  //b"),
                Arguments.of("'" + "x".repeat(100_000) + "'", "x".repeat(100_000)),
                Arguments.of("'" + "''".repeat(100_000) + "'", "'".repeat(100_000)));
    }

    @ParameterizedTest
    @MethodSource
    void textLiterals(String literal, String expected) {
        SetOp set = (SetOp) SolParser.parse("set x = " + literal).getFirst();
        assertEquals(new Expr.Literal(expected), set.expression());
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "match A('orders | 8",
            "match A('x) | 8",
            "match A(a) if A[0].s = 'pro | 23",
            "match A(a) if A[0].s = 'O''Brien | 23"})
    void anUnclosedQuoteIsAParseError(String query, int position) {
        var e = assertThrows(SolParseException.class, () -> SolParser.parse(query));
        assertEquals(position, e.position());
    }

    @Test
    void aQuoteInACommentIsIgnored() {
        assertEquals(1, SolParser.parse("// don't\nmatch A(a) // it's").size());
    }
}
