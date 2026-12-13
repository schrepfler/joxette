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
            // fixed cost: T = 1450, b = 1 ms -> 550, capped at 2x = 200
            " 100,  1000,  900, 2000, 50000, 200",
            "2000,  1300,  900, 2000, 50000, 2750",
            // elapsed == floor: b = 0, grow to the upper bound
            " 300,   900,  900, 2000, 50000, 600",
            " 300,   900,  900, 2000,   400, 400",
            // floor >= budget: today's formula
            "2000,  2500, 2000, 2000, 50000, 800",
            "2000,  2000, 2000, 2000, 50000, 1000",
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

    @Test
    void equalDurationAppliesKeepGrowing() {
        // rustfs P1: every apply costs ~1 s regardless of size; sizes must grow, not stall
        Duration floor = Duration.ZERO;
        int size = 100;
        for (int i = 0; i < 3; i++) {
            Duration took = Duration.ofMillis(1000);
            floor = ChunkSizer.floor(floor, took);
            int next = ChunkSizer.next(size, took, floor, Duration.ofSeconds(2), 50_000);
            assertThat(next).isEqualTo(size * 2);
            size = next;
        }
    }
}
