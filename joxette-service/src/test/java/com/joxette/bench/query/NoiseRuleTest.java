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

    @ParameterizedTest(name = "n={0} median {1} [{2}, {3}] → {4}")
    @CsvSource({
            "5, 100, 95, 105, true",     // both ends exactly at ±5 %
            "5, 100, 96, 104, true",
            "5, 100, 92, 100, false",    // half-width 4 %, but the low end 8 % below
            "5, 100, 100, 108, false",   // half-width 4 %, but the high end 8 % above
            "5, 100, 94.9, 105, false",
            "4, 100, 100, 100, false"})  // too few runs
    void stableWhenTheWholeIntervalIsWithinFivePercentOfTheMedian(int n, double median, double lo, double hi, boolean stable) {
        assertThat(NoiseRule.stable(n, median, lo, hi)).isEqualTo(stable);
    }

    @Test
    void aLopsidedIntervalWithASmallHalfWidthIsNotStable() {
        // the median sits at the interval's low end: half-width ~3.5 %, high end ~7 % above
        NoiseRule.Outcome o = NoiseRule.evaluate(List.of(100.0, 100.0, 100.0, 100.0, 100.0, 107.0, 107.0, 107.0, 107.0));
        assertThat(o.median()).isEqualTo(100.0);
        assertThat(o.hi()).isGreaterThan(105.0);
        assertThat((o.hi() - o.lo()) / 2).isLessThanOrEqualTo(0.05 * o.median());
        assertThat(o.stable()).isFalse();
    }
}
