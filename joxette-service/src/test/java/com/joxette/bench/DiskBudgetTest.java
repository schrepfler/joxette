package com.joxette.bench;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.OptionalDouble;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link DiskBudget}: a dataset's storage estimate and the go/no-go before building it. */
class DiskBudgetTest {

    static final long GB = 1_000_000_000L;

    @ParameterizedTest(name = "{0} messages, measured {1} B/msg -> {2} bytes")
    @CsvSource({
            // no measurement yet: 6900 B/message x messages x 3 lakes x 1.1
            "1000000, , 22770000000",
            "10000, , 227700000",
            // measured on a smaller tier of the same run
            "1000000, 5000, 16500000000",
    })
    void estimatesThreeLakesWithTenPercentHeadroom(long messages, Double measured, long expected) {
        OptionalDouble m = measured == null ? OptionalDouble.empty() : OptionalDouble.of(measured);
        assertThat(DiskBudget.estimate(messages, m)).isEqualTo(expected);
    }

    @Test
    void s2NeedsAtLeastTheSixtyGigabyteFloor() {
        long small = DiskBudget.estimate(10_000, OptionalDouble.empty());
        assertThat(DiskBudget.required("S2", small)).isEqualTo(60 * GB);
        assertThat(DiskBudget.required("S1", small)).isEqualTo(small);
        assertThat(DiskBudget.required("S3", small)).isEqualTo(60 * GB);
        assertThat(DiskBudget.required("S2", 228 * GB)).isEqualTo(228 * GB);
    }

    @ParameterizedTest(name = "free {0} GB, need {1} GB -> {2}")
    @CsvSource({"39, 23, true", "39, 228, false", "60, 60, true"})
    void checkSaysWhetherTheDatasetFitsAndWhy(long freeGb, long needGb, boolean fits) {
        DiskBudget.Check c = DiskBudget.check("S2", needGb * GB, freeGb * GB);
        assertThat(c.fits()).isEqualTo(fits);
        if (!fits) {
            assertThat(c.message()).contains("S2").contains(needGb + ".0 GB").contains(freeGb + ".0 GB")
                    .contains("abort");
        }
    }
}
