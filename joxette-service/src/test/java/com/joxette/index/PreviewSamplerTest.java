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

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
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
}
