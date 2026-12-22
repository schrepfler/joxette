package com.joxette.streams;

import com.sol.engine.SolOperation.SetOp;
import com.sol.expr.Expr;
import com.sol.parser.SolParser;
import com.sol.parser.SolProgram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SolParamTest {

    private static SolProgram program(String literal) {
        return SolParser.parseProgram("param x = " + literal + "\nmatch A(a)\nset A.v = $x");
    }

    private static SolParam param(String literal) {
        return SolParam.of(program(literal)).getFirst();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "5min       | {\"name\":\"x\",\"type\":\"duration\",\"default\":\"5min\"}",
            "3          | {\"name\":\"x\",\"type\":\"integer\",\"default\":3}",
            "-3         | {\"name\":\"x\",\"type\":\"integer\",\"default\":-3}",
            "1.5        | {\"name\":\"x\",\"type\":\"number\",\"default\":1.5}",
            "2.0        | {\"name\":\"x\",\"type\":\"number\",\"default\":2.0}",
            "'O''Brien' | {\"name\":\"x\",\"type\":\"string\",\"default\":\"O'Brien\"}",
            "'5min'     | {\"name\":\"x\",\"type\":\"string\",\"default\":\"5min\"}",
            "false      | {\"name\":\"x\",\"type\":\"boolean\",\"default\":false}",
    })
    void everyTypeHasItsWireForm(String literal, String json) {
        assertThat(JsonMapper.builder().build().writeValueAsString(param(literal))).isEqualTo(json);
    }

    /** The text is the same value as an override (parseDurationLiteral) and as a declaration's literal. */
    @ParameterizedTest
    @CsvSource({
            "0s, 0s", "1ms, 1ms", "1.5s, 1500ms", "90s, 90s", "60s, 1min", "2h, 2h", "1.5h, 90min", "1d, 1d",
            "24h, 1d", "8d, 8d", "2w, 2w", "-2s, -2s", "-1.5s, -1500ms", "-1ms, -1ms", "0.29s, 290ms", "4.35s, 4350ms",
            "0.4ms, 0s",                                       // SOL itself reads whole milliseconds only
            "9007199254740993ms, 9007199254740992ms",          // past 2^53: what the parser read
            "99999999999999999999w, 9223372036854775807ms",    // the longest duration SOL can hold
    })
    void aDurationsTextReadsBackToTheSameValue(String literal, String text) {
        Duration value = (Duration) program(literal).params().getFirst().defaultValue();

        assertThat(param(literal).defaultValue()).isEqualTo(text);
        assertThat(program(text).params().getFirst().defaultValue()).isEqualTo(value);
        SetOp bound = (SetOp) program("1s").bind(Map.of("x", text)).get(1);
        assertThat(bound.expression()).isEqualTo(new Expr.Literal(value));
    }

    @Test
    void declarationsKeepTheirOrder() {
        assertThat(SolParam.of(SolParser.parseProgram("param z = 1\nparam a = 'b'\nparam m = true\nmatch A(a)")))
                .containsExactly(new SolParam("z", "integer", 1L), new SolParam("a", "string", "b"),
                        new SolParam("m", "boolean", true));
        assertThat(SolParam.of(SolParser.parseProgram("match A(a)"))).isEqualTo(List.of());
    }
}
