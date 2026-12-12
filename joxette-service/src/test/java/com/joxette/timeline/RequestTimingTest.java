package com.joxette.timeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RequestTimingTest {

    @ParameterizedTest
    @CsvSource({
            // waitMs, queryMs, serviceMs, serializeMs, expected
            "1.25, 3.0, 10.0, 0.04, 'wait;dur=1.3, query;dur=3.0, build;dur=5.8, serialize;dur=0.0'",
            "0, 0, 0, 0, 'wait;dur=0.0, query;dur=0.0, build;dur=0.0, serialize;dur=0.0'",
            "5, 5, 8, 2, 'wait;dur=5.0, query;dur=5.0, build;dur=0.0, serialize;dur=2.0'"})
    void formatsOneDecimalAndFloorsBuildAtZero(double waitMs, double queryMs, double serviceMs, double serializeMs, String expected) {
        RequestTiming t = new RequestTiming();
        t.addWait(ms(waitMs));
        t.addQuery(ms(queryMs));
        t.setService(ms(serviceMs));
        t.setSerialize(ms(serializeMs));
        assertThat(t.header()).isEqualTo(expected);
    }

    @Test
    void sumsAcrossStatementsAndThreads() throws Exception {
        RequestTiming t = new RequestTiming();
        try (var pool = Executors.newFixedThreadPool(4)) {
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                fs.add(pool.submit(() -> {
                    t.addWait(Duration.ofMillis(1));
                    t.addQuery(Duration.ofMillis(2));
                }));
            }
            for (Future<?> f : fs) f.get();
        }
        t.setService(Duration.ofMillis(200));
        assertThat(t.header()).startsWith("wait;dur=40.0, query;dur=80.0, build;dur=80.0, ");
    }

    @Test
    void unboundRequestHasNoCurrentTiming() {
        assertThat(RequestTiming.current()).isNull();
        RequestTiming t = new RequestTiming();
        RequestTiming seen = RequestTiming.measure(t, RequestTiming::current);
        assertThat(seen).isSameAs(t);
        assertThat(RequestTiming.current()).isNull();
    }

    private static Duration ms(double v) {
        return Duration.ofNanos((long) (v * 1e6));
    }
}
