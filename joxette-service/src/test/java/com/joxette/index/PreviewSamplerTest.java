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
import org.junit.jupiter.params.provider.ValueSource;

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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void anEntitySourceMapsTypesToTheirTables_keepingTheConfiguredNameAsStoredIn() {
        // bootstrap types aren't validated: the table is entity_<normalize(type)>, as SchemaManager creates it
        PreviewSampler.Source src = PreviewSampler.Source.entity("feed", List.of("market", "Fixture", "fixture", "", "x;drop"));
        assertThat(src.kind()).isEqualTo("entity");
        assertThat(src.parts()).extracting(PreviewSampler.Part::name, PreviewSampler.Part::storedIn)
                .as("one part per table (the first configured name wins), a name with no table skipped")
                .containsExactly(org.assertj.core.groups.Tuple.tuple("entity_fixture", "Fixture"),
                        org.assertj.core.groups.Tuple.tuple("entity_market", "market"),
                        org.assertj.core.groups.Tuple.tuple("entity_x_drop", "x;drop"));
        assertThat(src.parts()).allSatisfy(p -> {
            assertThat(p.filterTopic()).isTrue();
            assertThat(p.generalRow()).isFalse();
        });
    }

    /**
     * {@code even} on an entity source spreads over positions, not rows: a position stored in c types must not be c
     * times as likely to be kept. k = ceil(positions / sample) and the kept positions are every k-th distinct one;
     * windowTotal stays the rows.
     */
    @ParameterizedTest(name = "positions={0} sample={1}")
    @CsvSource({"30, 10", "30, 7", "31, 4", "12, 12"})
    void evenOnAnEntitySourceKeepsEveryKthPosition(int positions, int sample) throws Exception {
        for (String type : List.of("t1", "t2", "t3")) DuckDBTestSupport.createEntityTable(conn, type);
        long rows = 0;
        for (int i = 0; i < positions; i++) {
            int copies = 1 + (i * 5 % 3);   // 1, 3, 2, 1, 3, 2, ...
            for (int c = 1; c <= copies; c++) {
                entityRow("t" + c, i, T0.plusMillis(i), T0, "v" + i);
                rows++;
            }
        }
        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.entity("feed", List.of("t1", "t2", "t3")),
                T0, T0.plusSeconds(60), sample, deadline(), new CancelToken());
        long k = Math.max(1, (positions + sample - 1) / sample);
        List<Long> expected = keptEvery(positions, k);
        assertThat(offsets(s)).containsExactlyElementsOf(expected);
        assertThat(s.windowTotal()).as("rows, copies included").isEqualTo(rows);
        assertThat(s.messages()).allSatisfy(m -> assertThat(m.storedIn()).isEqualTo("t1"));
    }

    /** Every payload statement of an entity source may re-read a month of values: batches grow to the whole sample. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"general", "entity"})
    void payloadBatchesGrowToTheSampleOnlyForEntitySources(String kind) throws Exception {
        DuckDBTestSupport.createEntityTable(conn, "t1");
        int n = 1200;
        for (int i = 0; i < n; i++) {
            if (kind.equals("general")) row(0, i, T0.plusMillis(i), T0, "v");
            else entityRow("t1", i, T0.plusMillis(i), T0, "v");
        }
        PreviewSampler sampler = sampler(1 << 20);
        List<Integer> batches = new ArrayList<>();
        sampler.hooks.fetchBatch = batches::add;
        PreviewSampler.Source src = kind.equals("general") ? PreviewSampler.Source.general("feed")
                : PreviewSampler.Source.entity("feed", List.of("t1"));
        PreviewSampler.Sample s = sampler.even(src, T0, T0.plusSeconds(60), n, deadline(), new CancelToken());
        assertThat(s.messages()).hasSize(n);
        assertThat(batches).containsExactlyElementsOf(kind.equals("general")
                ? List.of(PreviewSampler.FIRST_BATCH, 500, 500, n - PreviewSampler.FIRST_BATCH - 1000)
                : List.of(PreviewSampler.FIRST_BATCH, n - PreviewSampler.FIRST_BATCH));
    }

    @Test
    void aPayloadQueryJoinsOnTheChosenCopysTable() {
        PreviewSampler.Source src = PreviewSampler.Source.entity("feed", List.of("fixture", "market"));
        SqlQuery q = PreviewSampler.fetchQuery(src, List.of(new PreviewSampler.Narrow(0, 1, 10, 20, "market")));
        assertThat(q.sql()).contains("s.stored_in IS NOT DISTINCT FROM k.s");
        assertThat(q.params()).containsSubsequence(0, 1L, 20L, 0, "market");
    }

    /**
     * A position stored in several entity tables counts once: the newest-recorded copy, ties broken by the lowest type
     * name, and the payload is that copy's (its own value, so a mixed-up copy would show).
     */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"newest", "even"})
    void anEntitySourceKeepsOneCopyPerPosition_newestRecordedThenLowestType(String spread) throws Exception {
        DuckDBTestSupport.createEntityTable(conn, "fixture");
        DuckDBTestSupport.createEntityTable(conn, "market");
        DuckDBTestSupport.createEntityTable(conn, "zone");
        // offset 1: same recorded_at in all three types -> fixture (lowest name)
        entityRow("zone", 1, T0, T0, "z1");
        entityRow("market", 1, T0, T0, "m1");
        entityRow("fixture", 1, T0, T0, "f1");
        // offset 2: market's copy recorded later -> market
        entityRow("fixture", 2, T0.plusSeconds(1), T0, "f2");
        entityRow("market", 2, T0.plusSeconds(1), T0.plusSeconds(5), "m2");
        // another topic's row in the same table is not sampled
        DuckDBTestSupport.insertEntityRow(conn, "fixture", "e", 0, null, "other", 0, 3, T0.plusSeconds(2), T0, "k",
                "o3".getBytes(StandardCharsets.UTF_8));

        PreviewSampler.Source src = PreviewSampler.Source.entity("feed", List.of("zone", "market", "fixture"));
        PreviewSampler.Sample s = spread.equals("newest")
                ? sampler(1 << 20).newest(src, null, null, 10, deadline(), new CancelToken())
                : sampler(1 << 20).even(src, T0, T0.plusSeconds(60), 10, deadline(), new CancelToken());
        assertThat(s.sampledFrom()).isEqualTo("entity");
        List<String> got = s.messages().stream()
                .map(m -> m.message().offset() + ":" + m.storedIn() + ":" + new String(m.message().value(), StandardCharsets.UTF_8)
                        + ":" + m.storedMessageType() + ":" + m.message().topic())
                .toList();
        List<String> expected = List.of("1:fixture:f1:null:feed", "2:market:m2:null:feed");
        assertThat(got).containsExactlyElementsOf(spread.equals("newest") ? expected.reversed() : expected);
        if (spread.equals("even")) assertThat(s.windowTotal()).as("rows, copies included").isEqualTo(5L);
    }

    /** A payload query reads only the tables holding the batch's chosen copies (an entity table's values aren't pruned by time). */
    @Test
    void aPayloadQueryReadsOnlyTheTablesOfItsChosenCopies() {
        PreviewSampler.Source src = PreviewSampler.Source.entity("feed", List.of("fixture", "market", "zone"));
        SqlQuery q = PreviewSampler.fetchQuery(src, List.of(new PreviewSampler.Narrow(0, 1, 10, 20, "fixture"),
                new PreviewSampler.Narrow(0, 2, 11, 21, "zone")));
        assertThat(q.sql()).contains("lake.main.entity_fixture", "lake.main.entity_zone").doesNotContain("entity_market");
        assertThat(q.params()).contains("fixture", "zone").doesNotContain("market");
        SqlQuery g = PreviewSampler.fetchQuery(PreviewSampler.Source.general("feed"),
                List.of(new PreviewSampler.Narrow(0, 1, 10, 20, null)));
        assertThat(g.sql()).contains("lake.main.general_feed");
    }

    void entityRow(String type, long offset, Instant ts, Instant recordedAt, String value) throws Exception {
        DuckDBTestSupport.insertEntityRow(conn, type, "e" + offset, 0, "mt", "feed", 0, offset, ts, recordedAt, "k" + offset,
                value.getBytes(StandardCharsets.UTF_8));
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
        assertThat(q.sql()).contains("s.kafka_timestamp BETWEEN make_timestamptz(CAST(? AS BIGINT)) AND make_timestamptz(CAST(? AS BIGINT))")
                .contains("s.recorded_at BETWEEN make_timestamptz(CAST(? AS BIGINT)) AND make_timestamptz(CAST(? AS BIGINT))")
                .doesNotContain(" IN (").doesNotContain("'");
        assertThat(q.params().subList(q.params().size() - 4, q.params().size())).containsExactly(1_000L, 9_000L, 5L, 7L);
    }

    PreviewSampler.Pos pos(int partition, long offset) {
        return new PreviewSampler.Pos(partition, offset);
    }

    static List<PreviewSampler.Pos> positions(PreviewSampler.Sample s) {
        return s.messages().stream().map(PreviewSampler.SampledMessage::pos).toList();
    }

    void delete(long offset) {
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM lake.main.general_feed WHERE kafka_offset = ?")) {
            ps.setLong(1, offset);
            ps.executeUpdate();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void newestTopsUpAcrossPagesMadeOnlyOfTheBoundaryTimestamp() throws Exception {
        Instant t = T0.plusSeconds(10);
        for (int c = 0; c < 5; c++) row(0, 1, t, T0.plusSeconds(c), "one" + c);
        for (int c = 0; c < 5; c++) row(0, 2, t, T0.plusSeconds(c), "two" + c);
        row(0, 3, t, T0, "three");
        row(0, 0, T0, T0, "older");

        // batch 4: page 1 = copies of offset 1 (boundary t), page 2 = all at t again (atBoundary += rows), page 3 tops up
        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 3, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(1L, 2L, 3L);
        assertThat(s.messages().stream().map(m -> new String(m.message().value(), StandardCharsets.UTF_8)).toList())
                .containsExactly("one4", "two4", "three");
    }

    @Test
    void newestTopsUpWhenDistinctPositionsTieOnTheTimestampAtThePageEdge() throws Exception {
        for (int c = 0; c < 3; c++) row(0, 9, T0.plusSeconds(10), T0.plusSeconds(c), "x" + c);
        for (int p = 0; p < 3; p++) {
            DuckDBTestSupport.insertCassetteRow(conn, "feed", p, 5, T0.plusSeconds(9), T0, "k", "tie".getBytes(StandardCharsets.UTF_8), null);
        }
        row(0, 4, T0.plusSeconds(8), T0, "older");

        // sample 4 reads 5 rows a page: page 1 ends inside the tie at ts 9 (partitions 0 and 1), page 2 starts at partition 2
        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 4, deadline(), new CancelToken());

        assertThat(positions(s)).containsExactly(pos(0, 9), pos(0, 5), pos(1, 5), pos(2, 5));
    }

    @Test
    void newestDropsAPositionDeletedBeforeTheFetch() throws Exception {
        for (int i = 0; i < 4; i++) row(0, i, T0.plusSeconds(i), T0, "0123456789");
        PreviewSampler sampler = sampler(25);
        sampler.hooks.beforeFetch = () -> delete(3);

        PreviewSampler.Sample s = sampler.newest(PreviewSampler.Source.general("feed"), null, null, 4, deadline(), new CancelToken());

        assertThat(offsets(s)).as("the gone row costs nothing; the cap still stops after two").containsExactly(2L, 1L);
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void evenDropsAPositionDeletedBeforeTheFetch() throws Exception {
        for (int i = 0; i < 10; i++) row(0, i, T0.plusSeconds(i), T0, "v" + i);
        PreviewSampler sampler = sampler(1 << 20);
        sampler.hooks.beforeFetch = () -> delete(4);

        PreviewSampler.Sample s = sampler.even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 5,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 2L, 6L, 8L);
        assertThat(s.bytesTruncated()).isFalse();
    }

    @Test
    void evenNeverKeepsMoreThanTheSampleWhenRowsArriveAfterTheCount() throws Exception {
        for (int i = 0; i < 10; i++) row(0, i, T0.plusSeconds(i), T0, "v" + i);
        PreviewSampler sampler = sampler(1 << 20);
        sampler.hooks.afterEvenCount = () -> {
            try {
                for (int i = 10; i < 16; i++) row(0, i, T0.plusSeconds(i), T0, "late" + i);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };

        PreviewSampler.Sample s = sampler.even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 5,
                deadline(), new CancelToken());

        assertThat(offsets(s)).as("k = 2 from the count; arrivals are at the newest end").containsExactly(0L, 2L, 4L, 6L, 8L);
        assertThat(s.windowTotal()).isEqualTo(10L);
    }

    @Test
    void newestFetchesOnlyAboutTheCapsWorthOfRows() throws Exception {
        for (int i = 0; i < 500; i++) row(0, i, T0.plusMillis(i), T0, "0123456789");   // 10 bytes each
        PreviewSampler sampler = sampler(1000);
        List<Integer> batches = new ArrayList<>();
        sampler.hooks.fetchBatch = batches::add;

        PreviewSampler.Sample s = sampler.newest(PreviewSampler.Source.general("feed"), null, null, 500, deadline(), new CancelToken());

        assertThat(s.messages()).hasSize(100);
        assertThat(s.bytesTruncated()).isTrue();
        // first batch FIRST_BATCH; then (cap - bytes) / avg + 1 = (1000 - 320) / 10 + 1
        assertThat(batches).containsExactly(PreviewSampler.FIRST_BATCH, (1000 - PreviewSampler.FIRST_BATCH * 10) / 10 + 1);
    }

    @Test
    void evenFetchesFarFewerRowsThanItKeepsWhenTheCapThins() throws Exception {
        for (int i = 0; i < 2000; i++) row(0, i, T0.plusMillis(i), T0, "0123456789");
        PreviewSampler sampler = sampler(1000);
        List<Integer> batches = new ArrayList<>();
        sampler.hooks.fetchBatch = batches::add;

        PreviewSampler.Sample s = sampler.even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 2000,
                deadline(), new CancelToken());

        assertThat(offsets(s)).isEqualTo(keptEvery(2000, 32));   // the plan's rule: 63 rows of 10 bytes fit 1000
        assertThat(s.bytesTruncated()).isTrue();
        int fetched = batches.stream().mapToInt(Integer::intValue).sum();
        assertThat(fetched).as("rows fetched, batches %s", batches).isLessThan(600);
        assertThat(batches).allSatisfy(n -> assertThat(n).isLessThanOrEqualTo(PreviewSampler.FIRST_BATCH + 69));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, 2001})
    void aSampleOutsideOneTo2000IsRejected(int sample) {
        PreviewSampler sampler = sampler(1 << 20);
        PreviewSampler.Source src = PreviewSampler.Source.general("feed");
        assertThatThrownBy(() -> sampler.newest(src, null, null, sample, deadline(), new CancelToken()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sample");
        assertThatThrownBy(() -> sampler.even(src, T0, T0.plusSeconds(1), sample, deadline(), new CancelToken()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sample");
    }

    @ParameterizedTest
    @ValueSource(strings = {"feed", "general_x; DROP TABLE y", "general_", "entity_A", "lake.main.general_x", "general_x y"})
    void aPartNameMustBeACassetteTableName(String name) {
        assertThatThrownBy(() -> new PreviewSampler.Part(name, false, true, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"general_feed", "entity_order", "general_my_topic_1"})
    void aCassetteTableNameIsAValidPartName(String name) {
        assertThat(new PreviewSampler.Part(name, false, true, null).name()).isEqualTo(name);
    }
}
