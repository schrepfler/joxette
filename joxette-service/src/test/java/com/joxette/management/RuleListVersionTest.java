package com.joxette.management;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Golden vectors: the format is fixed (spec 5.6); a change needs a new prefix. Computed independently with Python json.dumps. */
class RuleListVersionTest {

    static final MatcherConfig MARKET = new MatcherConfig(7, 0, "marketSet", IdSource.VALUE, "$.marketSet.fixtureId");
    static final MatcherConfig HEADER = new MatcherConfig(null, 1, null, IdSource.HEADER, "fixture-id");

    static Stream<Arguments> entityVectors() {
        return Stream.of(
                Arguments.of("empty", List.of(), "[]", "4f53cda18c2baa0c"),
                Arguments.of("two matchers", List.of(MARKET, HEADER),
                        "[{\"id\":7,\"idExpression\":\"$.marketSet.fixtureId\",\"idSource\":\"value\",\"messageType\":\"marketSet\"},"
                                + "{\"id\":null,\"idExpression\":\"fixture-id\",\"idSource\":\"header\",\"messageType\":null}]",
                        "1f72bd56c27016f0"),
                Arguments.of("renamed", List.of(new MatcherConfig(7, 0, "marketSet v2", IdSource.VALUE, "$.marketSet.fixtureId"), HEADER),
                        "[{\"id\":7,\"idExpression\":\"$.marketSet.fixtureId\",\"idSource\":\"value\",\"messageType\":\"marketSet v2\"},"
                                + "{\"id\":null,\"idExpression\":\"fixture-id\",\"idSource\":\"header\",\"messageType\":null}]",
                        "4aeadac2268fa0eb"),
                Arguments.of("reordered", List.of(HEADER, MARKET),
                        "[{\"id\":null,\"idExpression\":\"fixture-id\",\"idSource\":\"header\",\"messageType\":null},"
                                + "{\"id\":7,\"idExpression\":\"$.marketSet.fixtureId\",\"idSource\":\"value\",\"messageType\":\"marketSet\"}]",
                        "2cb6d5e5aa8db9a6"),
                Arguments.of("escaping", List.of(new MatcherConfig(3, 0, "quo\"te é", IdSource.KEY, null)),
                        "[{\"id\":3,\"idExpression\":null,\"idSource\":\"key\",\"messageType\":\"quo\\\"te é\"}]",
                        "13d2770d03432d28"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("entityVectors")
    void entityMatcherVectors(String name, List<MatcherConfig> list, String canonical, String version) {
        assertThat(RuleListVersion.canonicalEntityMatchers(list)).isEqualTo(canonical);
        assertThat(RuleListVersion.entityMatchers(list)).isEqualTo(version);
    }

    @Test
    void ordinalsAreNotPartOfTheVersion() {
        MatcherConfig sameButOrdinal = new MatcherConfig(7, 5, "marketSet", IdSource.VALUE, "$.marketSet.fixtureId");
        assertThat(RuleListVersion.entityMatchers(List.of(sameButOrdinal))).isEqualTo(RuleListVersion.entityMatchers(List.of(MARKET)));
    }

    @Test
    void indexedFieldVector() {
        List<IndexedFieldConfig> fields = List.of(
                new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING),
                new IndexedFieldConfig("traceId", IdSource.HEADER, "x-trace-id", IndexedFieldType.STRING),
                new IndexedFieldConfig("k", IdSource.KEY, null, IndexedFieldType.LONG));
        assertThat(RuleListVersion.canonicalIndexedFields(fields)).isEqualTo(
                "[{\"expression\":\"$.status\",\"name\":\"status\",\"source\":\"value\",\"type\":\"string\"},"
                        + "{\"expression\":\"x-trace-id\",\"name\":\"traceId\",\"source\":\"header\",\"type\":\"string\"},"
                        + "{\"expression\":null,\"name\":\"k\",\"source\":\"key\",\"type\":\"long\"}]");
        assertThat(RuleListVersion.indexedFields(fields)).isEqualTo("03a89523e19c8920");
    }

    @ParameterizedTest(name = "[{0}] -> [{1}]")
    @CsvSource(value = {
            "'\"abc\"',abc",
            "'W/\"abc\"',abc",
            "abc,abc",
            "'*',NULL",
            "'  ',NULL",
            "NULL,NULL"}, nullValues = "NULL")
    void ifMatchParsing(String header, String expected) {
        assertThat(IfMatch.parse(header)).isEqualTo(expected);
    }
}
