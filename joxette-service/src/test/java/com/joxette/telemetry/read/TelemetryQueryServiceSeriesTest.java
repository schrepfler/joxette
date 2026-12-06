package com.joxette.telemetry.read;

import com.joxette.telemetry.read.support.LocalTelemetryLake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryQueryServiceSeriesTest {

    static final Instant FROM = Instant.parse("2026-12-05T10:00:00Z");
    static final Instant TO = Instant.parse("2026-12-05T10:01:00Z");
    static final Instant OLD_START = Instant.parse("2026-12-05T09:00:00Z");
    static final String WRITTEN = "joxette.messages.written";

    LocalTelemetryLake lake;
    TelemetryQueryService service;

    @BeforeEach
    void setUp() throws Exception {
        lake = LocalTelemetryLake.create();
        service = new TelemetryQueryService(lake, new TelemetrySql("main"), JsonMapper.builder().build());
    }

    @AfterEach
    void tearDown() throws Exception {
        lake.close();
    }

    private static Instant at(String hms) {
        return Instant.parse("2026-12-05T" + hms + "Z");
    }

    private void seedCounter(String instance, String topic, double base) throws Exception {
        String attrs = "{\"topic\":\"" + topic + "\"}";
        lake.sum(at("09:59:55"), OLD_START, WRITTEN, base + 90, instance, attrs, true);   // baseline, before window
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, base + 100, instance, attrs, true);  // +10
        lake.sum(at("10:00:15"), OLD_START, WRITTEN, base + 200, instance, attrs, true);  // +100
        lake.sum(at("10:00:15"), OLD_START, WRITTEN, base + 200, instance, attrs, true);  // repeated cumulative point
        lake.sum(at("10:00:25"), at("10:00:20"), WRITTEN, 50, instance, attrs, true);    // reset: new start time
    }

    private static List<Double> values(MetricSeries s) {
        return s.buckets().stream().map(SeriesBucket::value).toList();
    }

    @Test
    void aCounterCreatedMillisBeforeItsFirstPointDoesNotSpikeTheRate() throws Exception {
        // Micrometer's OTLP counter starts its clock at creation: 100 records, 5 ms of elapsed time
        lake.sum(at("10:00:05.005"), at("10:00:05"), WRITTEN, 100, "h:1", "{\"topic\":\"fresh\"}", true);

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, "topic=fresh", FROM, TO, 10L));

        assertThat(values(s).get(0)).isEqualTo(10.0);
    }

    @Test
    void zeroElapsedTimeYieldsNullNotInfinity() throws Exception {
        String attrs = "{\"topic\":\"same-ts\"}";
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, 10, "h:1", attrs, true);   // baseline (started before the window)
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, 11, "h:1", attrs, true);   // distinct point at the same instant

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, "topic=same-ts", FROM, TO, 10L));

        assertThat(values(s)).allSatisfy(v -> { if (v != null) assertThat(v).isFinite(); });
        assertThat(values(s).get(0)).isNull();
        assertThat(JsonMapper.builder().build().writeValueAsString(s)).doesNotContain("Infinity", "NaN");
    }

    @Test
    void counterIsAPerSecondRateWithDuplicatesDroppedResetsHandledAndGaps() throws Exception {
        seedCounter("h:1", "orders", 0);

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, "topic=orders", FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.COUNTER);
        assertThat(s.buckets()).extracting(SeriesBucket::t).containsExactly(
                at("10:00:00"), at("10:00:10"), at("10:00:20"), at("10:00:30"), at("10:00:40"), at("10:00:50"));
        assertThat(values(s)).containsExactly(1.0, 10.0, 5.0, null, null, null);
        assertThat(s.buckets()).allSatisfy(b -> assertThat(b.min()).isNull());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic=orders              | 1.0;10.0;5.0",
            "topic=payments            | 1.0;10.0;5.0",
            "''                        | 2.0;20.0;10.0",
            "instance=h:2              | 1.0;10.0;5.0",
            "instance=h:2,topic=orders | ''"
    })
    void tagsFilterTheSeries(String tags, String expected) throws Exception {
        seedCounter("h:1", "orders", 0);
        seedCounter("h:2", "payments", 1000);

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, tags, FROM, TO, 10L));

        List<Double> nonNull = values(s).stream().filter(v -> v != null).toList();
        List<Double> want = expected.isEmpty() ? List.of()
                : Arrays.stream(expected.split(";")).map(Double::valueOf).toList();
        assertThat(nonNull).containsExactlyElementsOf(want);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "SUM ; 30.0 ; 25.0 ; 35.0",
            "AVG ; 15.0 ; 12.5 ; 17.5",
            "MAX ; 20.0 ; 20.0 ; 20.0"
    })
    void gaugeSeriesAreCombinedByAggAfterPerSeriesAggregation(MetricSeriesQuery.SeriesAgg agg, double value, double min, double max)
            throws Exception {
        lake.gauge(at("10:00:02"), "joxette.consumer.lag", 5.0, null, "h:1", "{\"topic\":\"a\"}");
        lake.gauge(at("10:00:04"), "joxette.consumer.lag", 15.0, null, "h:1", "{\"topic\":\"a\"}");   // series A: avg 10, min 5, max 15
        lake.gauge(at("10:00:05"), "joxette.consumer.lag", 20.0, null, "h:2", "{\"topic\":\"a\"}");   // series B: 20/20/20
        lake.gauge(at("10:00:12"), "joxette.consumer.lag", 4.0, null, "h:1", "{\"topic\":\"a\"}");    // only A in the next bucket

        MetricSeries s = service.series(new MetricSeriesQuery("joxette.consumer.lag", Map.of(), FROM, TO, 10L, agg));

        assertThat(s.buckets().get(0)).isEqualTo(new SeriesBucket(at("10:00:00"), value, min, max));
        assertThat(s.buckets().get(1)).isEqualTo(new SeriesBucket(at("10:00:10"), 4.0, 4.0, 4.0));
        assertThat(s.buckets().get(2)).isEqualTo(new SeriesBucket(at("10:00:20"), null, null, null));
    }

    @Test
    void gaugeIsAvgMinMaxOverIntAndDoublePoints() throws Exception {
        lake.gauge(at("10:00:05"), "joxette.consumer.lag", 5.0, null, "h:1", "{\"topic\":\"orders\"}");
        lake.gauge(at("10:00:07"), "joxette.consumer.lag", null, 15L, "h:1", "{\"topic\":\"orders\"}");
        lake.gauge(at("10:00:07"), "joxette.consumer.lag", null, 15L, "h:1", "{\"topic\":\"orders\"}");

        MetricSeries s = service.series(MetricSeriesQuery.of("joxette.consumer.lag", null, FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.GAUGE);
        assertThat(s.buckets().getFirst()).isEqualTo(new SeriesBucket(at("10:00:00"), 10.0, 5.0, 15.0));
        assertThat(s.buckets().get(1).value()).isNull();
    }

    @Test
    void nonMonotonicSumIsAggregatedLikeAGauge() throws Exception {
        lake.sum(at("10:00:01"), OLD_START, "joxette.updown", 4, "h:1", "{}", false);
        lake.sum(at("10:00:02"), OLD_START, "joxette.updown", 8, "h:1", "{}", false);

        MetricSeries s = service.series(MetricSeriesQuery.of("joxette.updown", null, FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.GAUGE);
        assertThat(s.buckets().getFirst()).isEqualTo(new SeriesBucket(at("10:00:00"), 6.0, 4.0, 8.0));
    }

    @Test
    void histogramIsTheMeanOfTheDeltas() throws Exception {
        lake.histogram(at("09:59:55"), OLD_START, "joxette.write", "ms", 10, 100, "h:1", "{\"topic\":\"orders\"}");
        lake.histogram(at("10:00:05"), OLD_START, "joxette.write", "ms", 12, 140, "h:1", "{\"topic\":\"orders\"}");

        MetricSeries s = service.series(MetricSeriesQuery.of("joxette.write", null, FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.HISTOGRAM);
        assertThat(s.unit()).isEqualTo("ms");
        assertThat(s.buckets().getFirst().value()).isEqualTo(20.0);
    }

    @Test
    void anUnknownMetricIsAllGaps() {
        MetricSeries s = service.series(MetricSeriesQuery.of("nope", null, FROM, TO, 10L));

        assertThat(s.kind()).isNull();
        assertThat(s.buckets()).hasSize(6).allSatisfy(b -> assertThat(b.value()).isNull());
    }

    @Test
    void seriesTailReturnsTheNonEmptyTrailingTwoBuckets() throws Exception {
        seedCounter("h:1", "orders", 0);

        List<SeriesBucket> tail = service.seriesTail(
                new LiveKey.Series(WRITTEN, Map.of("topic", "orders"), 10), at("10:00:27"));

        assertThat(tail).containsExactly(
                new SeriesBucket(at("10:00:10"), 10.0, null, null),
                // the reset bucket is 7 s old at now=10:00:27: 50 records / 7 s, not 50 / the full 10 s step
                new SeriesBucket(at("10:00:20"), 50.0 / 7, null, null));
    }

    @Test
    void counterRateIsTrueRateWhenTheExportIntervalExceedsTheStep() throws Exception {
        String attrs = "{\"topic\":\"orders\"}";
        // exported every 60 s at 5 records/s: +300 per export
        lake.sum(at("09:58:30"), OLD_START, WRITTEN, 0, "h:1", attrs, true);
        lake.sum(at("09:59:30"), OLD_START, WRITTEN, 300, "h:1", attrs, true);
        lake.sum(at("10:00:30"), OLD_START, WRITTEN, 600, "h:1", attrs, true);
        lake.sum(at("10:01:30"), OLD_START, WRITTEN, 900, "h:1", attrs, true);

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, "topic=orders", FROM, at("10:02:00"), 10L));

        // only the interval ending in bucket 10:00:30 and the one ending in 10:01:30 have data
        assertThat(s.buckets().stream().filter(b -> b.value() != null))
                .extracting(SeriesBucket::t, SeriesBucket::value)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(at("10:00:30"), 5.0),
                        org.assertj.core.groups.Tuple.tuple(at("10:01:30"), 5.0));
    }

    @Test
    void aDeltaWhosePreviousPointIsInAnEarlierBucketUsesTheRealElapsedTime() throws Exception {
        String attrs = "{}";
        lake.sum(at("10:00:02"), OLD_START, WRITTEN, 100, "h:1", attrs, true);
        lake.sum(at("10:00:32"), OLD_START, WRITTEN, 190, "h:1", attrs, true); // +90 over 30 s = 3/s

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, null, FROM, TO, 10L));

        assertThat(values(s)).containsExactly(null, null, null, 3.0, null, null);
    }

    @Test
    void seriesTailOfAPartiallyFilledBucketIsTheTrueRate() throws Exception {
        String attrs = "{\"topic\":\"orders\"}";
        lake.sum(at("09:59:55"), OLD_START, WRITTEN, 0, "h:1", attrs, true);
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, 10, "h:1", attrs, true);
        lake.sum(at("10:00:15"), OLD_START, WRITTEN, 20, "h:1", attrs, true);
        lake.sum(at("10:00:21"), OLD_START, WRITTEN, 26, "h:1", attrs, true); // 6 s into the bucket, 1/s

        List<SeriesBucket> tail = service.seriesTail(
                new LiveKey.Series(WRITTEN, Map.of("topic", "orders"), 10), at("10:00:22"));

        assertThat(tail).containsExactly(
                new SeriesBucket(at("10:00:10"), 1.0, null, null),
                new SeriesBucket(at("10:00:20"), 1.0, null, null));
    }

    @Test
    void aResetAfterDowntimeMeasuresElapsedFromTheNewStartAndLiveAgreesWithHistory() throws Exception {
        String attrs = "{\"topic\":\"orders\"}";
        // 5 minutes of downtime: the last pre-restart point is at 10:00:05, the counter restarts at 10:05:00
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, 1000, "h:1", attrs, true);
        lake.sum(at("10:05:03"), at("10:05:00"), WRITTEN, 30, "h:1", attrs, true);    // 30 records in 3 s
        lake.sum(at("10:05:13"), at("10:05:00"), WRITTEN, 130, "h:1", attrs, true);   // +100 in 10 s

        MetricSeries history = service.series(MetricSeriesQuery.of(WRITTEN, "topic=orders", at("10:00:00"), at("10:05:20"), 10L));
        List<SeriesBucket> tail = service.seriesTail(
                new LiveKey.Series(WRITTEN, Map.of("topic", "orders"), 10), at("10:05:15"));

        SeriesBucket postRestart = new SeriesBucket(at("10:05:00"), 3.0, null, null);   // 30 / max(3 s, step 10 s)
        assertThat(history.buckets()).filteredOn(b -> b.t().equals(at("10:05:00"))).containsExactly(postRestart);
        assertThat(history.buckets()).filteredOn(b -> b.t().equals(at("10:05:10"))).extracting(SeriesBucket::value).containsExactly(10.0);
        assertThat(tail).contains(postRestart);
        // the live tail and the history GET give the same value for every bucket they share
        for (SeriesBucket live : tail) {
            assertThat(history.buckets()).filteredOn(b -> b.t().equals(live.t())).containsExactly(live);
        }
    }

    @Test
    void aStillFillingBucketAfterAResetShowsTheTrueRateNotARamp() throws Exception {
        String attrs = "{\"topic\":\"orders\"}";
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, 1000, "h:1", attrs, true);
        lake.sum(at("10:05:03"), at("10:05:00"), WRITTEN, 30, "h:1", attrs, true);   // restart, 30 records

        // 4 s into the 10 s bucket: 30 records / 4 s, not 30 / 10 s
        SeriesBucket expected = new SeriesBucket(at("10:05:00"), 7.5, null, null);
        List<SeriesBucket> tail = service.seriesTail(new LiveKey.Series(WRITTEN, Map.of("topic", "orders"), 10), at("10:05:04"));
        MetricSeries history = service.series(
                MetricSeriesQuery.of(WRITTEN, "topic=orders", at("10:05:00"), at("10:05:10"), 10L), at("10:05:04"));

        assertThat(tail).containsExactly(expected);
        assertThat(history.buckets()).containsExactly(expected);
        // once the bucket has closed the floor is the full step again
        assertThat(service.series(MetricSeriesQuery.of(WRITTEN, "topic=orders", at("10:05:00"), at("10:05:10"), 10L),
                at("10:05:30")).buckets()).containsExactly(new SeriesBucket(at("10:05:00"), 3.0, null, null));
    }
}
