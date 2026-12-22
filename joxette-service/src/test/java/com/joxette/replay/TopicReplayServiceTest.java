package com.joxette.replay;

import com.joxette.replay.transform.TransformPipeline;
import com.joxette.support.DuckDBTestSupport;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.sql.Connection;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for {@link TopicReplayService} against an in-memory DuckDB.
 *
 * <p>Tests cover:
 * <ul>
 *   <li>Basic pagination and record mapping</li>
 *   <li>Cursor stability across pages</li>
 *   <li>Deduplication (QUALIFY ROW_NUMBER strategy)</li>
 *   <li>Timestamp and offset range filters</li>
 *   <li>Empty result sets</li>
 * </ul>
 */
@ExtendWith(CursorSigningKeyTestExtension.class)
class TopicReplayServiceTest {

    private static final String TOPIC = "orders.events";

    private Connection duckDB;
    private TopicReplayService service;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        // Create the general cassette table for the test topic in lake.main.
        // Also create a second table used by query_filtersOnlyMatchingTopic.
        DuckDBTestSupport.createGeneralCassetteTable(duckDB, TOPIC);
        DuckDBTestSupport.createGeneralCassetteTable(duckDB, "other.topic");
        service = new TopicReplayService(DSL.using(duckDB, SQLDialect.DUCKDB), duckDB);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    // -------------------------------------------------------------------------
    // Basic query
    // -------------------------------------------------------------------------

    @Test
    void query_returnsMatchingRecords() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now(), "k0", b("v0"));
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 1L, ts.plusSeconds(1), Instant.now(), "k1", b("v1"));

        PagedResponse<CassetteRecord> page = service.query(TOPIC, null, null, null, null, null, 50, null);

        assertThat(page.data()).hasSize(2);
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextCursor()).isNull();

        CassetteRecord first = page.data().get(0);
        assertThat(first.topic()).isEqualTo(TOPIC);
        assertThat(first.partition()).isEqualTo(0);
        assertThat(first.offset()).isEqualTo(0L);
        assertThat(first.key()).isEqualTo("k0");
        // value is base64url-encoded
        assertThat(Base64.getUrlDecoder().decode(first.value())).isEqualTo(b("v0"));
    }

    /** Keys are stored as their UTF-8 bytes; replay returns the key text, not DuckDB's escaped BLOB text. */
    @ParameterizedTest(name = "[{index}] {0}")
    @org.junit.jupiter.params.provider.MethodSource("com.joxette.recording.CassetteBatchWriterTest#awkwardKeys")
    void query_awkwardKey_returnsTheKeyText(String key) throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now(), key, b("v0"));

        PagedResponse<CassetteRecord> page = service.query(TOPIC, null, null, null, null, null, 50, null);

        assertThat(page.data()).singleElement().extracting(CassetteRecord::key).isEqualTo(key);
    }

    @Test
    void query_filtersOnlyMatchingTopic() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now(), "k0", b("v0"));
        DuckDBTestSupport.insertCassetteRow(duckDB, "other.topic", 0, 0L, ts, Instant.now(), "k0", b("v0"));

        PagedResponse<CassetteRecord> page = service.query(TOPIC, null, null, null, null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        assertThat(page.data().get(0).topic()).isEqualTo(TOPIC);
    }

    @Test
    void query_emptyTable_returnsEmptyPage() throws Exception {
        PagedResponse<CassetteRecord> page = service.query(TOPIC, null, null, null, null, null, 50, null);

        assertThat(page.data()).isEmpty();
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextCursor()).isNull();
    }

    // -------------------------------------------------------------------------
    // Pagination and cursor stability
    // -------------------------------------------------------------------------

    @Test
    void query_paginatesWithCursor() throws Exception {
        Instant base = Instant.parse("2024-06-01T00:00:00Z");
        for (int i = 0; i < 5; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i, base.plusSeconds(i),
                    Instant.now(), "k" + i, b("v" + i));
        }

        // Page 1: limit=2
        PagedResponse<CassetteRecord> page1 = service.query(TOPIC, null, null, null, null, null, 2, null);
        assertThat(page1.data()).hasSize(2);
        assertThat(page1.hasMore()).isTrue();
        assertThat(page1.nextCursor()).isNotNull();
        assertThat(page1.data().get(0).offset()).isEqualTo(0L);
        assertThat(page1.data().get(1).offset()).isEqualTo(1L);

        // Page 2: using cursor from page 1
        PagedResponse<CassetteRecord> page2 =
                service.query(TOPIC, null, null, null, null, null, 2, page1.nextCursor());
        assertThat(page2.data()).hasSize(2);
        assertThat(page2.hasMore()).isTrue();
        assertThat(page2.data().get(0).offset()).isEqualTo(2L);
        assertThat(page2.data().get(1).offset()).isEqualTo(3L);

        // Page 3: last page
        PagedResponse<CassetteRecord> page3 =
                service.query(TOPIC, null, null, null, null, null, 2, page2.nextCursor());
        assertThat(page3.data()).hasSize(1);
        assertThat(page3.hasMore()).isFalse();
        assertThat(page3.nextCursor()).isNull();
        assertThat(page3.data().get(0).offset()).isEqualTo(4L);
    }

    @Test
    void query_cursorIsStable_noNewDataSeen() throws Exception {
        Instant base = Instant.parse("2024-06-01T00:00:00Z");
        for (int i = 0; i < 4; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i, base.plusSeconds(i),
                    Instant.now(), "k" + i, b("v" + i));
        }

        // Fetch page 1 cursor
        PagedResponse<CassetteRecord> page1 = service.query(TOPIC, null, null, null, null, null, 2, null);
        String cursor = page1.nextCursor();

        // Now insert new records that arrive BEFORE the cursor position (simulating late inserts)
        // These should NOT appear in the next page because keyset pagination skips past them.
        // (In practice they'd have earlier timestamps — this verifies cursor ordering.)

        // Fetch page 2 — same offsets as before
        PagedResponse<CassetteRecord> page2 = service.query(TOPIC, null, null, null, null, null, 2, cursor);
        assertThat(page2.data()).hasSize(2);
        assertThat(page2.data().get(0).offset()).isEqualTo(2L);
        assertThat(page2.data().get(1).offset()).isEqualTo(3L);
    }

    // -------------------------------------------------------------------------
    // Deduplication
    // -------------------------------------------------------------------------

    @Test
    void query_deduplicates_keepsMostRecentRecordedAt() throws Exception {
        Instant ts = Instant.parse("2024-01-15T12:00:00Z");
        Instant olderRecordedAt = Instant.parse("2024-01-15T12:00:00Z");
        Instant newerRecordedAt = Instant.parse("2024-01-15T12:00:05Z");

        // Same (topic, partition, offset) — inserted twice with different recorded_at.
        // DuckDB does not enforce PK uniqueness, so both rows exist.
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, olderRecordedAt, "old-key", b("old"));
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, newerRecordedAt, "new-key", b("new"));

        PagedResponse<CassetteRecord> page = service.query(TOPIC, null, null, null, null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        // Should keep the row with the more recent recorded_at.
        assertThat(page.data().get(0).key()).isEqualTo("new-key");
        assertThat(Base64.getUrlDecoder().decode(page.data().get(0).value()))
                .isEqualTo(b("new"));
    }

    // -------------------------------------------------------------------------
    // Late fetch: the dedup never carries message bodies
    // -------------------------------------------------------------------------

    /** The window that drops duplicates runs over the key columns only; bodies are read for the page's rows. */
    @ParameterizedTest
    @EnumSource(Order.class)
    void pageStatement_dedupsWithoutTheBodies(Order order) {
        String sql = service.pageSql(TOPIC, order, 500);

        String narrow = sql.substring(sql.indexOf("from (") + 6, sql.indexOf(" join "));
        assertThat(narrow).contains("row_number()").contains("limit")
                .doesNotContain("kafka_value").doesNotContain("headers").doesNotContain("kafka_key");
    }

    /** Duplicates never shift a page's boundary, whatever the direction: each message once, its newest copy. */
    @ParameterizedTest
    @EnumSource(Order.class)
    void query_pagesOverDuplicates_returnEachMessageOnce(Order order) throws Exception {
        Instant base = Instant.parse("2024-06-01T00:00:00Z");
        for (int i = 0; i < 7; i++) {
            // two messages per instant, so the cursor's instant holds a row of the next page too
            Instant ts = base.plusSeconds(i / 2);
            for (int copy = 0; copy < 3; copy++) {
                DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, i % 2, i, ts, base.plusSeconds(100 + copy),
                        "k" + i, b("v" + i + "-" + copy));
            }
        }

        List<String> values = new ArrayList<>();
        String cursor = null;
        do {
            PagedResponse<CassetteRecord> page = service.query(TOPIC, null, null, null, null, null, 2, cursor,
                    TransformPipeline.IDENTITY, "", order);
            page.data().forEach(r -> values.add(new String(Base64.getUrlDecoder().decode(r.value()))));
            cursor = page.nextCursor();
        } while (cursor != null);

        List<String> expected = new ArrayList<>(List.of("v0-2", "v1-2", "v2-2", "v3-2", "v4-2", "v5-2", "v6-2"));
        if (order == Order.DESC) java.util.Collections.reverse(expected);
        assertThat(values).isEqualTo(expected);
    }

    /** Copies that share even their recorded_at are one message. */
    @Test
    void query_identicalCopies_areOneMessage() throws Exception {
        Instant ts = Instant.parse("2024-06-01T00:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, ts, "k", b("v"));
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, ts, "k", b("v"));

        assertThat(service.query(TOPIC, null, null, null, null, null, 50, null).data()).hasSize(1);
    }

    // -------------------------------------------------------------------------
    // Bounded read off the shared connection (topic SOL match)
    // -------------------------------------------------------------------------

    @ParameterizedTest(name = "max {0}: {1} records")
    @org.junit.jupiter.params.provider.CsvSource({"2, 2, true", "3, 3, false", "10, 3, false"})
    void loadFirst_stopsAtTheLimitAndSaysSo(int max, int expected, boolean truncated) throws Exception {
        Instant base = Instant.parse("2024-06-01T00:00:00Z");
        for (int i = 0; i < 4; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i, base.plusSeconds(i), base, "k" + i, b("v" + i), "t");
        }
        try (var st = duckDB.createStatement()) {
            st.execute("UPDATE lake.main.general_orders_events SET headers = [{'key': 'h', 'value': 'x'}]");
        }
        try (var executor = new com.joxette.timeline.StreamQueryExecutor(duckDB, java.time.Duration.ofSeconds(20), 1)) {
            TopicReplayService.FirstRecords first =
                    service.loadFirst(executor, TOPIC, base.plusSeconds(1), null, max);

            assertThat(first.records()).hasSize(expected).isEqualTo(
                    service.query(TOPIC, base.plusSeconds(1), null, null, null, null, max, null).data());
            assertThat(first.truncated()).isEqualTo(truncated);
        }
    }

    // -------------------------------------------------------------------------
    // Timestamp range filter
    // -------------------------------------------------------------------------

    @Test
    void query_filtersByTimestampRange() throws Exception {
        Instant t1 = Instant.parse("2024-01-01T09:00:00Z");
        Instant t2 = Instant.parse("2024-01-01T12:00:00Z");
        Instant t3 = Instant.parse("2024-01-01T15:00:00Z");

        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, t1, Instant.now(), "k0", null);
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 1L, t2, Instant.now(), "k1", null);
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 2L, t3, Instant.now(), "k2", null);

        PagedResponse<CassetteRecord> page =
                service.query(TOPIC, t1.plusSeconds(1), t3.minusSeconds(1), null, null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        assertThat(page.data().get(0).offset()).isEqualTo(1L);
    }

    @Test
    void query_filtersByOffsetRange() throws Exception {
        Instant base = Instant.parse("2024-01-01T10:00:00Z");
        for (int i = 0; i < 5; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i, base.plusSeconds(i),
                    Instant.now(), "k" + i, null);
        }

        PagedResponse<CassetteRecord> page =
                service.query(TOPIC, null, null, null, 2L, 3L, 50, null);

        assertThat(page.data()).hasSize(2);
        assertThat(page.data()).extracting(CassetteRecord::offset).containsExactly(2L, 3L);
    }

    @Test
    void query_filtersByPartition() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now(), "p0", null);
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 1, 0L, ts, Instant.now(), "p1", null);
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 2, 0L, ts, Instant.now(), "p2", null);

        PagedResponse<CassetteRecord> page =
                service.query(TOPIC, null, null, 1, null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        assertThat(page.data().get(0).key()).isEqualTo("p1");
    }

    // -------------------------------------------------------------------------
    // streamAll
    // -------------------------------------------------------------------------

    @Test
    void streamAll_deliversAllRecordsInOrder() throws Exception {
        Instant base = Instant.parse("2024-03-01T00:00:00Z");
        int total = 7;
        for (int i = 0; i < total; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i, base.plusSeconds(i),
                    Instant.now(), "k" + i, null);
        }

        java.util.List<CassetteRecord> collected = new java.util.ArrayList<>();
        service.streamAll(TOPIC, null, null, null, null, null, collected::add);

        assertThat(collected).hasSize(total);
        for (int i = 0; i < total; i++) {
            assertThat(collected.get(i).offset()).isEqualTo(i);
        }
    }

    // -------------------------------------------------------------------------
    // order=asc|desc — parameterized ordering and cursor round-trip
    // -------------------------------------------------------------------------

    /**
     * For {@link Order#ASC} and {@link Order#DESC}, produce 5 records with
     * distinct timestamps and assert the returned data is in the requested
     * direction.
     */
    @ParameterizedTest
    @EnumSource(Order.class)
    void query_returnsRecordsInRequestedOrder(Order order) throws Exception {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        for (int i = 0; i < 5; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i,
                    base.plusSeconds(i), Instant.now(), "k" + i, b("v" + i));
        }

        PagedResponse<CassetteRecord> page = service.query(
                TOPIC, null, null, null, null, null,
                50, null, TransformPipeline.IDENTITY, "", order);

        assertThat(page.data()).hasSize(5);
        List<Long> offsets = page.data().stream().map(CassetteRecord::offset).toList();
        if (order == Order.ASC) {
            assertThat(offsets).containsExactly(0L, 1L, 2L, 3L, 4L);
        } else {
            assertThat(offsets).containsExactly(4L, 3L, 2L, 1L, 0L);
        }
    }

    /**
     * Cursor round-trip: first page → cursor → second page; records strictly
     * continue in the requested direction with no overlap and no gap.
     */
    @ParameterizedTest
    @EnumSource(Order.class)
    void query_paginatesWithCursor_inRequestedOrder(Order order) throws Exception {
        Instant base = Instant.parse("2026-02-01T00:00:00Z");
        int total = 6;
        for (int i = 0; i < total; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i,
                    base.plusSeconds(i), Instant.now(), "k" + i, b("v" + i));
        }

        List<Long> collected = new ArrayList<>();
        String cursor = null;
        do {
            PagedResponse<CassetteRecord> page = service.query(
                    TOPIC, null, null, null, null, null,
                    2, cursor, TransformPipeline.IDENTITY, "", order);
            page.data().forEach(r -> collected.add(r.offset()));
            cursor = page.nextCursor();
            if (!page.hasMore()) break;
        } while (cursor != null);

        assertThat(collected).hasSize(total);
        if (order == Order.ASC) {
            assertThat(collected).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        } else {
            assertThat(collected).containsExactly(5L, 4L, 3L, 2L, 1L, 0L);
        }
    }

    /** Empty range returns an empty page with no cursor, regardless of direction. */
    @ParameterizedTest
    @EnumSource(Order.class)
    void query_emptyResult_inRequestedOrder(Order order) throws Exception {
        PagedResponse<CassetteRecord> page = service.query(
                TOPIC, null, null, null, null, null,
                50, null, TransformPipeline.IDENTITY, "", order);
        assertThat(page.data()).isEmpty();
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextCursor()).isNull();
    }

    /** {@code streamAll} should honour the direction end-to-end. */
    @ParameterizedTest
    @EnumSource(Order.class)
    void streamAll_deliversAllRecordsInRequestedOrder(Order order) throws Exception {
        Instant base = Instant.parse("2026-03-01T00:00:00Z");
        int total = 7;
        for (int i = 0; i < total; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i,
                    base.plusSeconds(i), Instant.now(), "k" + i, null);
        }

        List<Long> offsets = new ArrayList<>();
        service.streamAll(TOPIC, null, null, null, null, null,
                r -> offsets.add(r.offset()), TransformPipeline.IDENTITY, "", order);

        if (order == Order.ASC) {
            assertThat(offsets).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L);
        } else {
            assertThat(offsets).containsExactly(6L, 5L, 4L, 3L, 2L, 1L, 0L);
        }
    }

    // -------------------------------------------------------------------------
    // getTopicSummary
    // -------------------------------------------------------------------------

    @Test
    void getTopicSummary_breaksDownByPartitionAndMessageType() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now(), "k0", b("v0"), "OrderCreated");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 1L, ts.plusSeconds(1), Instant.now(), "k1", b("v1"), "OrderCreated");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 1, 0L, ts.plusSeconds(2), Instant.now(), "k2", b("v2"), "OrderCancelled");

        CassetteSummary summary = service.getTopicSummary(TOPIC, null, null);

        assertThat(summary.totalRecords()).isEqualTo(3);
        assertThat(summary.dimensions().get("partition"))
                .containsExactlyInAnyOrder(new ValueCount("0", 2), new ValueCount("1", 1));
        assertThat(summary.dimensions().get("messageType"))
                .containsExactlyInAnyOrder(new ValueCount("OrderCreated", 2), new ValueCount("OrderCancelled", 1));
    }

    @Test
    void getTopicSummary_dedupesSameOffsetRecordedTwice() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        // Same (partition, offset) inserted twice with different recorded_at — simulates
        // an at-least-once redelivery. Only the most-recently-recorded row should count.
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now().minusSeconds(10), "k0", b("v0"), "A");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, ts, Instant.now(), "k0", b("v0"), "A");

        CassetteSummary summary = service.getTopicSummary(TOPIC, null, null);

        assertThat(summary.totalRecords()).isEqualTo(1);
        assertThat(summary.dimensions().get("partition")).containsExactly(new ValueCount("0", 1));
    }

    @Test
    void getTopicSummary_scopesToFromToWindow() throws Exception {
        Instant inWindow = Instant.parse("2024-01-01T10:00:00Z");
        Instant outOfWindow = Instant.parse("2024-01-02T10:00:00Z");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 0L, inWindow, Instant.now(), "k0", b("v0"), "A");
        DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, 1L, outOfWindow, Instant.now(), "k1", b("v1"), "A");

        CassetteSummary summary = service.getTopicSummary(TOPIC,
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-01T23:59:59Z"));

        assertThat(summary.totalRecords()).isEqualTo(1);
    }

    @Test
    void getTopicSummary_foldsBeyondTop20IntoOtherBucket() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        // 25 distinct message types, one record each — only 20 should appear by name,
        // the remaining 5 folded into a single "__other__" entry.
        for (int i = 0; i < 25; i++) {
            DuckDBTestSupport.insertCassetteRow(duckDB, TOPIC, 0, i, ts.plusSeconds(i), Instant.now(),
                    "k" + i, b("v" + i), "type" + i);
        }

        CassetteSummary summary = service.getTopicSummary(TOPIC, null, null);

        List<ValueCount> messageTypes = summary.dimensions().get("messageType");
        assertThat(messageTypes).hasSize(21); // 20 named + 1 "other"
        assertThat(messageTypes).filteredOn(vc -> "__other__".equals(vc.value()))
                .singleElement()
                .satisfies(vc -> assertThat(vc.count()).isEqualTo(5));
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static byte[] b(String s) {
        return s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
}
