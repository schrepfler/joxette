package com.joxette.bench.lake;

import com.joxette.bench.BenchStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link BloomProbe} against a real store: it must come back with an outcome and the evidence behind it. */
@Tag("benchmark")
class BloomProbeTest {

    static BenchStore store;

    @BeforeAll
    static void setUp() {
        store = BenchStore.start();
    }

    @AfterAll
    static void tearDown() {
        if (store != null) store.close();
    }

    @Test
    void reportsAnOutcomeWithEvidence() {
        BloomProbe.Outcome outcome = BloomProbe.run(store);

        System.out.println("[bench-bloom] written=" + outcome.written() + " usedForSkipping=" + outcome.usedForSkipping()
                + "\n" + outcome.evidence());
        assertThat(outcome.evidence()).contains("DuckDB v").contains("parquet_metadata").contains("row groups touched")
                .contains("validity: ok").contains("10 row groups of 2048 rows")
                .contains("CAST(v.k AS VARCHAR) IN").contains("TRY_CAST(v.n AS BIGINT)").contains("plain column: s =")
                .contains("conclusion:");
        if (outcome.usedForSkipping()) assertThat(outcome.written()).isTrue();
    }
}
