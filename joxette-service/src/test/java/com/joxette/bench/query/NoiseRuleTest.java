package com.joxette.bench.query;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** The warm-run noise rule (spec 6.5): a seeded bootstrap of the median, stable within ±5 %. */
class NoiseRuleTest {

    static Stream<Arguments> constantSamples() {
        return Stream.of(
                Arguments.of(5, 12.0),
                Arguments.of(9, 0.75),
                Arguments.of(25, 300.0));
    }

    @ParameterizedTest(name = "{0} × {1} ms")
    @MethodSource("constantSamples")
    void constantSamplesAreStableWithAZeroWidthInterval(int n, double ms) {
        NoiseRule.Outcome o = NoiseRule.evaluate(Collections.nCopies(n, ms));
        assertThat(o.stable()).isTrue();
        assertThat(o.median()).isEqualTo(ms);
        assertThat(o.lo()).isEqualTo(ms);
        assertThat(o.hi()).isEqualTo(ms);
        assertThat(o.p90()).isEqualTo(ms);
    }

    static Stream<Arguments> spreadSamples() {
        return Stream.of(
                Arguments.of(List.of(70.0, 130.0, 100.0, 72.0, 128.0)),
                Arguments.of(List.of(130.0, 70.0, 75.0, 125.0, 100.0)),
                Arguments.of(List.of(100.0, 130.0, 70.0, 130.0, 70.0)));
    }

    @ParameterizedTest
    @MethodSource("spreadSamples")
    void samplesSpreadThirtyPercentAreNotStableAfterFive(List<Double> samples) {
        NoiseRule.Outcome o = NoiseRule.evaluate(samples);
        assertThat(o.stable()).isFalse();
        assertThat(o.lo()).isLessThan(o.median());
        assertThat(o.hi()).isGreaterThan(o.median());
    }

    @Test
    void fewerThanFiveSamplesAreNeverStable() {
        assertThat(NoiseRule.evaluate(List.of(10.0, 10.0, 10.0, 10.0)).stable()).isFalse();
    }

    @Test
    void theBootstrapIsSeeded() {
        List<Double> samples = List.of(9.0, 11.0, 10.0, 10.5, 9.5, 12.0, 8.0);
        assertThat(NoiseRule.evaluate(samples)).isEqualTo(NoiseRule.evaluate(samples));
    }

    @ParameterizedTest(name = "[{0}, {1}] vs [{2}, {3}] → {4}")
    @CsvSource({
            "10, 12, 11, 13, false",   // overlapping
            "10, 12, 12, 14, false",   // touching
            "11, 13, 10, 12, false",   // overlapping, other order
            "10, 12, 13, 15, true",    // disjoint
            "13, 15, 10, 12, true"})   // disjoint, other order
    void differOnlyWhenIntervalsDoNotOverlap(double aLo, double aHi, double bLo, double bHi, boolean differ) {
        NoiseRule.Outcome a = new NoiseRule.Outcome(true, (aLo + aHi) / 2, aLo, aHi, aHi);
        NoiseRule.Outcome b = new NoiseRule.Outcome(true, (bLo + bHi) / 2, bLo, bHi, bHi);
        assertThat(NoiseRule.differ(a, b)).isEqualTo(differ);
    }
}
