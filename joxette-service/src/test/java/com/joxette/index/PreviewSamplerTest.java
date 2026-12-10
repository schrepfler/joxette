package com.joxette.index;

import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewSamplerTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    PreviewSampler sampler(long maxBytes) {
        return new PreviewSampler(executor, maxBytes, Clock.systemUTC());
    }

    void row(int partition, long offset, Instant ts, Instant recordedAt, String value) throws Exception {
        DuckDBTestSupport.insertCassetteRow(conn, "feed", partition, offset, ts, recordedAt, "k" + offset,
                value.getBytes(StandardCharsets.UTF_8), "type-" + offset);
    }

    static Deadline deadline() {
        return Deadline.in(Duration.ofSeconds(5));
    }

    static List<Long> offsets(PreviewSampler.Sample s) {
        return s.messages().stream().map(m -> m.message().offset()).toList();
    }

    @Test
    void newestWithoutAWindowTakesTheNewestPositions() throws Exception {
        for (int i = 0; i < 6; i++) row(0, i, T0.plusSeconds(i), T0, "v" + i);

        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 3, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(5L, 4L, 3L);
        assertThat(s.windowTotal()).isNull();
        assertThat(s.sampledFrom()).isEqualTo("general");
        assertThat(s.messages().getFirst().storedMessageType()).isEqualTo("type-5");
        assertThat(s.messages().getFirst().recorded()).isTrue();
    }

    @Test
    void newestKeepsTheNewestRecordedCopyOfAPosition() throws Exception {
        row(0, 1, T0, T0, "old copy");
        row(0, 1, T0, T0.plusSeconds(30), "new copy");
        row(0, 0, T0.minusSeconds(1), T0, "other");

        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(1L, 0L);
        assertThat(new String(s.messages().getFirst().message().value(), StandardCharsets.UTF_8)).isEqualTo("new copy");
    }

    @Test
    void newestTopsUpWhenCopiesLeaveTheSampleShort() throws Exception {
        for (int c = 0; c < 6; c++) row(0, 9, T0.plusSeconds(10), T0.plusSeconds(c), "copy" + c);   // 6 copies of one position
        row(0, 8, T0.plusSeconds(9), T0, "p8");
        row(0, 7, T0.plusSeconds(8), T0, "p7");
        row(0, 6, T0.plusSeconds(7), T0, "p6");

        // sample 3 reads ceil(3 * 1.1) = 4 rows per page: the first page holds copies only
        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 3, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(9L, 8L, 7L);
        assertThat(new String(s.messages().getFirst().message().value(), StandardCharsets.UTF_8)).isEqualTo("copy5");
    }

    @Test
    void newestStopsAtTheByteCapNewestFirst() throws Exception {
        for (int i = 0; i < 5; i++) row(0, i, T0.plusSeconds(i), T0, "0123456789");   // 10 bytes each

        PreviewSampler.Sample s = sampler(25).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(4L, 3L);   // 10 + 10; a third would pass 25
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void evenKeepsEveryKthRowAndCountsTheWindowsRows() throws Exception {
        for (int i = 0; i < 10; i++) row(0, i, T0.plusSeconds(i), T0, "v" + i);

        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 5,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 2L, 4L, 6L, 8L);
        assertThat(s.windowTotal()).isEqualTo(10L);
        assertThat(s.bytesTruncated()).isFalse();
    }

    @Test
    void evenKeepsOneCopyPerPosition_theNewestRecorded() throws Exception {
        row(0, 0, T0, T0, "old");
        row(0, 0, T0, T0.plusSeconds(5), "new");
        row(0, 1, T0.plusSeconds(1), T0, "a");
        row(0, 2, T0.plusSeconds(2), T0, "b");

        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 4,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 1L, 2L);
        assertThat(new String(s.messages().getFirst().message().value(), StandardCharsets.UTF_8)).isEqualTo("new");
        assertThat(s.windowTotal()).as("rows, copies included").isEqualTo(4L);
    }

    @Test
    void evenThinsEvenlyAtTheByteCap() throws Exception {
        for (int i = 0; i < 8; i++) row(0, i, T0.plusSeconds(i), T0, "0123456789");

        PreviewSampler.Sample s = sampler(35).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 8,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 4L);
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void aSingleValueLargerThanTheCapIsTakenAlone() throws Exception {
        row(0, 0, T0, T0, "0123456789");
        row(0, 1, T0.plusSeconds(1), T0, "0123456789");
        PreviewSampler.Sample s = sampler(5).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());
        assertThat(offsets(s)).containsExactly(1L);
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void aFetchLargerThanOneBatchKeepsTheOrder() throws Exception {
        for (int i = 0; i < PreviewSampler.FETCH_BATCH + 20; i++) row(0, i, T0.plusMillis(i), T0, "v");
        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60),
                PreviewSampler.FETCH_BATCH + 20, deadline(), new CancelToken());
        assertThat(offsets(s)).hasSize(PreviewSampler.FETCH_BATCH + 20).isSorted();
    }

    @Test
    void storedInIsBoundNotInlined() {
        java.util.List<Object> params = new java.util.ArrayList<>();
        String relation = PreviewSampler.Source.general("feed").relation(false, params);
        assertThat(relation).doesNotContain("'").contains("CAST(? AS VARCHAR) AS stored_in");
        assertThat(params).containsExactly((Object) null);
    }

    @Test
    void aTopicWithoutATableSamplesNothing() {
        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("nothing.here"), null, null, 5,
                deadline(), new CancelToken());
        assertThat(s.messages()).isEmpty();
    }

    @Test
    void theNewestQueryIsATopN() throws Exception {
        SqlQuery q = PreviewSampler.newestNarrow(PreviewSampler.Source.general("feed"), null, null, null, 550, 0);
        try (PreparedStatement ps = conn.prepareStatement("EXPLAIN " + q.sql())) {
            q.bind(ps);
            StringBuilder plan = new StringBuilder();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) plan.append(rs.getString(2));
            }
            assertThat(plan.toString()).as("DuckDB 2.0 prints the operator as \"Top N\"").containsAnyOf("TOP_N", "Top N");
        }
    }

    @Test
    void aSingleOverCapValueWithNothingElseToTakeIsNotTruncated_newest() throws Exception {
        row(0, 0, T0, T0, "0123456789");
        PreviewSampler.Sample s = sampler(5).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());
        assertThat(offsets(s)).containsExactly(0L);
        assertThat(s.bytesTruncated()).as("no candidate was dropped").isFalse();
    }

    @Test
    void aSingleOverCapValueWithNothingElseToTakeIsNotTruncated_even() throws Exception {
        row(0, 0, T0, T0, "0123456789");
        PreviewSampler.Sample s = sampler(5).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 5,
                deadline(), new CancelToken());
        assertThat(offsets(s)).containsExactly(0L);
        assertThat(s.bytesTruncated()).as("no candidate was dropped").isFalse();
    }

    @Test
    void evenTakesASingleOverCapValueAloneWhenOthersWereKept() throws Exception {
        row(0, 0, T0, T0, "0123456789");
        row(0, 1, T0.plusSeconds(1), T0, "0123456789");
        PreviewSampler.Sample s = sampler(5).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 5,
                deadline(), new CancelToken());
        assertThat(offsets(s)).containsExactly(0L);
        assertThat(s.bytesTruncated()).isTrue();
    }

    /**
     * The plan's rule, computed independently: k = ceil(total / sample), keep rows whose index is a multiple of k, then
     * double the step while more than one row is kept and their values exceed the cap. The sampler fetches values only
     * for kept rows and thins while fetching; its answer must be the same.
     */
    @ParameterizedTest(name = "rows={0} sample={1} cap={2}")
    @CsvSource({
            "40, 10, 1000000",
            "40, 10, 120",
            "40, 40, 60",
            "37, 9, 75",
            "1200, 1200, 1000000",
            "1200, 1200, 9000",
            "1200, 700, 3000",
            "1200, 1200, 40",
    })
    void evenMatchesThePlansRule(int rows, int sample, long cap) throws Exception {
        List<Integer> lengths = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            int len = 1 + (i * 7 % 13) * 3;
            lengths.add(len);
            row(0, i, T0.plusMillis(i), T0, "x".repeat(len));
        }
        long k = Math.max(1, (rows + sample - 1) / sample);
        long step = k;
        List<Long> expected = keptEvery(rows, step);
        while (expected.size() > 1 && bytesOf(expected, lengths) > cap) {
            step *= 2;
            expected = keptEvery(rows, step);
        }

        PreviewSampler.Sample s = sampler(cap).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), sample,
                deadline(), new CancelToken());

        assertThat(offsets(s)).isEqualTo(expected);
        assertThat(s.bytesTruncated()).isEqualTo(step > k);
        assertThat(s.windowTotal()).isEqualTo((long) rows);
    }

    static List<Long> keptEvery(int rows, long step) {
        List<Long> out = new ArrayList<>();
        for (long i = 0; i < rows; i += step) out.add(i);
        return out;
    }

    static long bytesOf(List<Long> offsets, List<Integer> lengths) {
        long n = 0;
        for (long o : offsets) n += lengths.get((int) o);
        return n;
    }

    @Test
    void thePayloadFetchIsBoundedByATimeRangeNotAnInList() {
        List<PreviewSampler.Narrow> rows = List.of(
                new PreviewSampler.Narrow(0, 1, 1_000L, 5L, null),
                new PreviewSampler.Narrow(1, 2, 9_000L, 6L, null),
                new PreviewSampler.Narrow(0, 3, 4_000L, 7L, null));
        SqlQuery q = PreviewSampler.fetchQuery(PreviewSampler.Source.general("feed"), rows);
        assertThat(q.sql()).contains("kafka_timestamp BETWEEN make_timestamptz(CAST(? AS BIGINT)) AND make_timestamptz(CAST(? AS BIGINT))")
                .doesNotContain(" IN (").doesNotContain("'");
        assertThat(q.params().subList(q.params().size() - 2, q.params().size())).containsExactly(1_000L, 9_000L);
    }
}
