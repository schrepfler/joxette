package com.joxette.reroute;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ChunkSizerTest {

    @ParameterizedTest
    @CsvSource({
            // current, elapsed ms, floor ms, budget ms, cap, next
            "2000,  1000,    0, 2000, 50000, 2000",
            "2000,  2000,    0, 2000, 50000, 1000",
            "2000,   500,    0, 2000, 50000, 4000",
            "2000,     0,    0, 2000, 50000, 4000",
            "2000,  4000,    0, 2000, 50000, 500",
            "3000,   600,    0, 2000,  2500, 2500",
            // fixed cost: model 550, proportional fit 145
            " 100,  1000,  900, 2000, 50000, 145",
            "2000,  1300,  900, 2000, 50000, 2231",
            // elapsed == floor: b = 0, grow to the upper bound
            " 100,   900,  900, 2000, 50000, 161",
            " 300,   900,  900, 2000,   400, 400"
            // proportional cost 0.5 ms/msg: 2000 in 1000 ms is its own floor, stays at the fit
            ,"2000,  1000, 1000, 2000, 50000, 3000",
            "3000,  1500, 1000, 2000, 50000, 3000",
            // floor >= budget: today's formula
            "2000,  2500, 2000, 2000, 50000, 800",
            "2000,  2000, 2000, 2000, 50000, 1000",
            // floor near the budget: T = 1950 ms, proportional fit 2000*1950/1900 = 2053
            "2000,  1900, 1900, 2000, 50000, 2053",
            // fixed cost above 75 % of the budget must not collapse: f 1600, T 1800, b 0.1 ms -> 2000, fit 1059
            "1000,  1700, 1600, 2000, 50000, 1059",
    })
    void nextAccountsForFixedApplyCost(int current, long elapsedMs, long floorMs, long budgetMs, int cap, int next) {
        assertThat(ChunkSizer.next(current, Duration.ofMillis(elapsedMs), Duration.ofMillis(floorMs),
                Duration.ofMillis(budgetMs), cap)).isEqualTo(next);
    }

    @Test
    void floorIsTheSmallestAppliedDuration() {
        Duration f = ChunkSizer.floor(Duration.ZERO, Duration.ofMillis(1000));
        assertThat(f).isEqualTo(Duration.ofMillis(1000));
        f = ChunkSizer.floor(f, Duration.ofMillis(900));
        assertThat(f).isEqualTo(Duration.ofMillis(900));
        assertThat(ChunkSizer.floor(f, Duration.ofMillis(1500))).isEqualTo(Duration.ofMillis(900));
        assertThat(ChunkSizer.floor(f, Duration.ZERO)).isEqualTo(Duration.ofMillis(900));
    }

    /** Sizes the loop proposes while each apply costs {@code fixedMs + perMsMs * n}; the floor is the min applied. */
    private static java.util.List<Integer> loop(double fixedMs, double perMsMs, int start, int steps) {
        Duration budget = Duration.ofSeconds(2);
        Duration floor = Duration.ZERO;
        int size = start;
        java.util.List<Integer> sizes = new java.util.ArrayList<>();
        for (int i = 0; i < steps; i++) {
            Duration took = Duration.ofNanos(Math.round((fixedMs + perMsMs * size) * 1_000_000));
            floor = ChunkSizer.floor(floor, took);
            size = ChunkSizer.next(size, took, floor, budget, 50_000);
            sizes.add(size);
        }
        return sizes;
    }

    @Test
    void proportionalCostSettlesWithinBudget() {
        java.util.List<Integer> sizes = loop(0, 0.5, 2000, 12);
        assertThat(sizes).allSatisfy(n -> assertThat(0.5 * n).isLessThanOrEqualTo(0.8 * 2000.0));
        assertThat(sizes.subList(6, 12)).containsOnly(sizes.get(11));
    }

    @Test
    void fixedCostGrowsToUsefulSizeWithinBudget() {
        java.util.List<Integer> sizes = loop(900, 0.1, 100, 15);
        assertThat(sizes).allSatisfy(n -> assertThat(900 + 0.1 * n).isLessThanOrEqualTo(2000.0));
        assertThat(sizes.stream().mapToInt(Integer::intValue).max().getAsInt()).isGreaterThanOrEqualTo(2000);
    }

    @Test
    void highFixedCostDoesNotCollapse() {
        // fixed cost 80 % of the budget: T stays above the floor, so chunks keep growing instead of decaying to 1
        java.util.List<Integer> sizes = loop(1600, 0.1, 1000, 15);
        assertThat(sizes).allSatisfy(n -> assertThat(n).isGreaterThanOrEqualTo(1000));
        assertThat(sizes).allSatisfy(n -> assertThat(1600 + 0.1 * n).isLessThanOrEqualTo(2000.0));
    }
}
