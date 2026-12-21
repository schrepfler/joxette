package com.sol.parser;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ParseErrorPositionTest {

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', value = {
            "match A(a >> B(b)|10",
            "'match A(a)\nset A.topic = 1'|23",
            "'match A(a)\nfilter A.x = '|23"})
    void positionOfParseError(String query, int position) {
        SolParseException e = assertThrows(SolParseException.class, () -> SolParser.parseProgram(query));
        assertEquals(position, e.position());
    }
}
