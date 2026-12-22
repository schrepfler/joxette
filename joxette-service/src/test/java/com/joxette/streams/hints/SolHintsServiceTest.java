package com.joxette.streams.hints;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.api.error.RequestCancelledException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.hints.SolHints.EventHints;
import com.joxette.streams.hints.SolHints.FieldHint;
import com.joxette.streams.hints.SolHints.ValueCount;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import com.joxette.timeline.TimelineRequests;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** The sampling statements against a real DuckLake. */
class SolHintsServiceTest {

    private static final String TYPE = "order";
    private static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");
    private static final Instant R0 = Instant.parse("2026-12-10T10:00:00Z");
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @TempDir Path dir;

    private final ConfigRepository config = mock(ConfigRepository.class);
    private final SolIndexFields indexFields = mock(SolIndexFields.class);
    private Connection duckDB;
    private Connection executorBase;
    private StreamQueryExecutor executor;
    private long offset;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        executorBase = ((DuckDBConnection) duckDB).duplicate();
        executor = new StreamQueryExecutor(executorBase, TIMEOUT, 1);
        when(config.findEntityType(TYPE)).thenReturn(Optional.of(new EntityTypeConfig(TYPE, 16, null)));
        when(indexFields.fieldsByTopic(TYPE)).thenReturn(Map.of());
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        duckDB.close();
    }

    private SolHintsService service(Duration timeout, long batchBytes) {
        return new SolHintsService(executor, indexFields, config, timeout, batchBytes, 0);
    }

    private SolHints hints(Instant from, Instant to) throws Exception {
        return service(TIMEOUT, SolHintsService.BATCH_BYTES).hints(TYPE, from, to);
    }

    private SolHints hints() throws Exception {
        return hints(null, null);
    }

    private void row(String id, String type, String topic, long off, Instant ts, Instant recordedAt, String value)
            throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, id, 0, type, topic, 0, off, ts, recordedAt, "k",
                value == null ? null : value.getBytes());
    }

    private void row(String type, String topic, Instant ts, String value) throws Exception {
        row("e1", type, topic, offset++, ts, R0, value);
    }

    /** {@code n} messages {@code {"n": 0 … n-1}} of one event, one per second from {@code from}, recorded at {@code recordedAt}. */
    private void bulk(String type, int n, Instant from, Instant recordedAt) throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("""
                    INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, message_type, topic, kafka_offset,
                        kafka_partition, kafka_timestamp, kafka_value)
                    SELECT TIMESTAMPTZ '%s', 'e' || (i %% 7), i %% 7, '%s', 'bulk', i, 3, TIMESTAMPTZ '%s' + to_seconds(i),
                        CAST('{"n":' || i || '}' AS BLOB) FROM range(%d) r(i)""".formatted(recordedAt, type, from, n));
        }
    }

    private static EventHints event(SolHints h, String name) {
        return h.events().stream().filter(e -> e.name().equals(name)).findFirst()
                .orElseThrow(() -> new AssertionError("no event " + name));
    }

    private static FieldHint field(EventHints e, String name) {
        return e.fields().stream().filter(f -> f.name().equals(name)).findFirst()
                .orElseThrow(() -> new AssertionError("no field " + name));
    }

    private static List<String> names(SolHints h) {
        return h.events().stream().map(EventHints::name).toList();
    }

    @Test
    void eventsAreNamedByMessageTypeElseTopicNewestFirst() throws Exception {
        row("checkout", "orders.events", T0, "{\"plan\":\"pro\"}");
        row(null, "orders.events", T0.plusSeconds(1), "{\"x\":1}");

        SolHints h = hints();

        assertThat(h.sampledPerEvent()).isEqualTo(200);
        assertThat(h.eventsCut()).isFalse();
        assertThat(names(h)).containsExactly("orders.events", "checkout");
        assertThat(event(h, "checkout").sampled()).isEqualTo(1);
        assertThat(field(event(h, "checkout"), "plan").values()).containsExactly(new ValueCount("pro", 1));
        assertThat(event(h, "orders.events").fields()).extracting(FieldHint::name).containsExactly("x");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRareEventNextToABusyOneIsSampledAndABusyOneGivesItsNewest200(boolean flushed) throws Exception {
        bulk("view", 1000, T0, R0);
        row("refund", "orders.events", T0.minusSeconds(3600), "{\"reason\":\"late\"}");
        row("refund", "orders.events", T0.minusSeconds(7200), null);
        if (flushed) DuckDBTestSupport.flushInlinedData(duckDB);

        SolHints h = hints();

        assertThat(event(h, "refund").sampled()).isEqualTo(2);
        assertThat(field(event(h, "refund"), "reason").present()).isEqualTo(0.5);
        FieldHint n = field(event(h, "view"), "n");
        assertThat(event(h, "view").sampled()).isEqualTo(200);
        assertThat(n.min()).isEqualTo(800L);
        assertThat(n.max()).isEqualTo(999L);
        assertThat(n.distinct()).isEqualTo(200);
        assertThat(n.example()).isEqualTo("999");
    }

    @Test
    void theWindowIsInclusiveAtBothEnds() throws Exception {
        bulk("view", 100, T0, R0);

        FieldHint n = field(event(hints(T0.plusSeconds(10), T0.plusSeconds(20)), "view"), "n");
        assertThat(n.min()).isEqualTo(10L);
        assertThat(n.max()).isEqualTo(20L);
        assertThat(field(event(hints(T0.plusSeconds(90), null), "view"), "n").min()).isEqualTo(90L);
        assertThat(field(event(hints(null, T0.plusSeconds(9)), "view"), "n").max()).isEqualTo(9L);
        assertThat(hints(T0.plusSeconds(500), null).events()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"50,false", "51,true"})
    void atMostFiftyEventsTheOnesWithTheNewestMessages(int events, boolean cut) throws Exception {
        for (int i = 0; i < events; i++) row("ev" + i, "t", T0.plusSeconds(i), "{\"a\":1}");

        SolHints h = hints();

        assertThat(h.events()).hasSize(50).allSatisfy(e -> assertThat(e.fields()).hasSize(1));
        assertThat(h.eventsCut()).isEqualTo(cut);
        assertThat(names(h).getFirst()).isEqualTo("ev" + (events - 1));
        assertThat(names(h).contains("ev0")).isEqualTo(!cut);
    }

    @Test
    void aMessageRecordedTwiceCountsOnceAndUsesOneOfThe200() throws Exception {
        bulk("view", 300, T0, R0);
        bulk("view", 300, T0, R0.plusSeconds(60));
        bulk("view", 300, T0, R0.plusSeconds(60));   // also with an equal recorded_at

        EventHints view = event(hints(), "view");

        assertThat(view.sampled()).isEqualTo(200);
        assertThat(field(view, "n").min()).isEqualTo(100L);
        assertThat(field(view, "n").present()).isEqualTo(1.0);
    }

    @Test
    void aMessageRecordedAgainUnderAnotherTypeIsOnlyTheLatestCopysEvent() throws Exception {
        row("e1", "old", "t", 7, T0, R0, "{\"a\":1}");
        row("e2", "new", "t", 7, T0, R0.plusSeconds(1), "{\"b\":1}");

        SolHints h = hints();

        assertThat(names(h)).containsExactly("new");
        assertThat(event(h, "new").sampled()).isEqualTo(1);
        assertThat(event(h, "new").fields()).extracting(FieldHint::name).containsExactly("b");
    }

    @Test
    void messagesOver256KiBAreSkipped() throws Exception {
        String shell = "{\"big\":\"\"}";
        int limit = 256 * 1024;
        row("doc", "t", T0, "{\"big\":\"" + "x".repeat(limit - shell.length()) + "\"}");
        row("doc", "t", T0.plusSeconds(1), "{\"big\":\"" + "x".repeat(limit - shell.length() + 1) + "\"}");
        row("doc", "t", T0.plusSeconds(2), "{\"small\":1}");
        row("huge", "t", T0, "{\"big\":\"" + "x".repeat(limit) + "\"}");

        SolHints h = hints();

        assertThat(event(h, "doc").sampled()).isEqualTo(2);
        assertThat(field(event(h, "doc"), "big").distinct()).isEqualTo(1);
        assertThat(field(event(h, "doc"), "small").present()).isEqualTo(0.5);
        assertThat(event(h, "huge")).isEqualTo(new EventHints("huge", 0, List.of()));
    }

    /** However little one statement may load, the answer is the same. */
    @ParameterizedTest
    @ValueSource(longs = {1, 100, 1000})
    void payloadsAreReadInBatchesOfBoundedSize(long batchBytes) throws Exception {
        bulk("view", 30, T0, R0);
        row("checkout", "orders.events", T0.plusSeconds(5), "{\"plan\":\"" + "p".repeat(100) + "\"}");
        row("checkout", "orders.events", T0.plusSeconds(6), null);

        SolHints h = service(TIMEOUT, batchBytes).hints(TYPE, null, null);

        assertThat(h).isEqualTo(hints());
        assertThat(h.events()).extracting(EventHints::sampled).containsExactly(30, 2);
    }

    @Test
    void indexFieldsOfTheEventsTopics() throws Exception {
        when(indexFields.fieldsByTopic(TYPE)).thenReturn(Map.of(
                "orders.events", List.of(
                        new IndexedFieldConfig("tier", IdSource.VALUE, "$.tier", IndexedFieldType.STRING),
                        new IndexedFieldConfig("trace", IdSource.HEADER, "trace-id", IndexedFieldType.STRING)),
                "elsewhere", List.of(new IndexedFieldConfig("no", IdSource.VALUE, "$.no", IndexedFieldType.LONG))));
        row("checkout", "orders.events", T0, "{\"tier\":\"gold\",\"ix_tier\":\"payload\"}");
        row("checkout", "payments.events", T0.plusSeconds(1), "{\"tier\":\"free\"}");
        row("other", "payments.events", T0, "{\"tier\":\"free\"}");

        SolHints h = hints();

        EventHints checkout = event(h, "checkout");
        assertThat(checkout.fields()).extracting(FieldHint::name).containsExactly("tier", "ix_tier", "ix_trace");
        assertThat(field(checkout, "ix_tier")).isEqualTo(new FieldHint("ix_tier", "text", true, 0.5, 1,
                List.of(new ValueCount("gold", 1)), null, null, null));
        assertThat(field(checkout, "ix_trace")).isEqualTo(new FieldHint("ix_trace", "text", true, 0, 0, List.of(), null,
                null, null));
        assertThat(event(h, "other").fields()).extracting(FieldHint::name).containsExactly("tier");
    }

    @Test
    void anUnknownTypeIsNotFound() {
        assertThatThrownBy(() -> service(TIMEOUT, 1000).hints("nope", null, null)).isInstanceOf(ResourceNotFoundException.class);
    }

    /** One data file: 200 messages of one event, {@code minutes} after the first file's, messages and recording alike. */
    private void file(String type, int minutes) throws Exception {
        file(type, 200, T0.plusSeconds(60L * minutes), T0.plusSeconds(60L * minutes), R0.plusSeconds(60L * minutes));
    }

    /** One data file: {@code n} messages of one event, half of them sent at each time. */
    private void file(String type, int n, Instant sent, Instant alsoSent, Instant recordedAt) throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("""
                    INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, message_type, topic, kafka_offset,
                        kafka_partition, kafka_timestamp, kafka_value)
                    SELECT TIMESTAMPTZ '%s', 'e1', 0, '%s', 't', %d + i, 0,
                        CASE WHEN i %% 2 = 0 THEN TIMESTAMPTZ '%s' ELSE TIMESTAMPTZ '%s' END, CAST('{"a":1}' AS BLOB)
                    FROM range(%d) r(i)""".formatted(recordedAt, type, offset, sent, alsoSent, n));
        }
        offset += n;
        DuckDBTestSupport.flushInlinedData(duckDB);
    }

    private static final Duration DAY = Duration.ofDays(1);

    /** 300 messages in the window of day 4 to 6, then three files whose range covers it, with {@code inside} of theirs in it. */
    private void wideFiles(int inside) throws Exception {
        file("early", 300, T0.plus(DAY.multipliedBy(5)), T0.plus(DAY.multipliedBy(5)), R0);
        for (int i = 1; i <= 3; i++) file("wide", 400, T0, T0.plus(DAY.multipliedBy(10)), R0.plusSeconds(60L * i));
        if (inside > 0) file("late", inside, T0.plus(DAY.multipliedBy(5)), T0.plus(DAY.multipliedBy(5)), R0.plusSeconds(600));
    }

    private static final Instant DAY_4 = T0.plus(DAY.multipliedBy(4)), DAY_6 = T0.plus(DAY.multipliedBy(6));

    @ParameterizedTest
    @CsvSource({"0,early", "10,late early", "199,late early"})
    void whenTheNewestFilesHoldLittleOfTheWindowAllAreRead(int inside, String events) throws Exception {
        wideFiles(inside);

        SolHints h = limited(2, DAY_4, DAY_6);

        assertThat(names(h)).containsExactlyInAnyOrder(events.split(" "));
        assertThat(event(h, "early").sampled()).isEqualTo(200);
        assertThat(h.recordedFrom()).isNull();
    }

    @Test
    void enoughMessagesInTheNewestFilesAreKept() throws Exception {
        wideFiles(200);

        SolHints h = limited(2, DAY_4, DAY_6);

        assertThat(names(h)).containsExactly("late");
        assertThat(h.recordedFrom()).isEqualTo(R0.plusSeconds(180));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 10})
    void theFewMessagesFoundAreTheAnswerWhenReadingAllFails(int inside) throws Exception {
        wideFiles(inside);
        StreamQueryExecutor slow = org.mockito.Mockito.spy(executor);
        org.mockito.Mockito.doAnswer(call -> {
            String sql = call.<SqlQuery>getArgument(0).sql();
            if (sql.contains("WITH messages") && !sql.contains("recorded_at >= ?")) {
                throw UpstreamUnavailableException.database("timed out", null);
            }
            return call.callRealMethod();
        }).when(slow).query(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(com.joxette.timeline.Deadline.class));
        SolHintsService service = new SolHintsService(slow, indexFields, config, TIMEOUT, SolHintsService.BATCH_BYTES, 2);

        if (inside == 0) {
            assertThatThrownBy(() -> service.hints(TYPE, DAY_4, DAY_6)).isInstanceOf(UpstreamUnavailableException.class);
        } else {
            SolHints h = service.hints(TYPE, DAY_4, DAY_6);
            assertThat(event(h, "late").sampled()).isEqualTo(inside);
            assertThat(h.recordedFrom()).isEqualTo(R0.plusSeconds(180));
        }
    }

    private SolHints limited(int maxFiles, Instant from, Instant to) throws Exception {
        return new SolHintsService(executor, indexFields, config, TIMEOUT, SolHintsService.BATCH_BYTES, maxFiles).hints(TYPE, from, to);
    }

    @ParameterizedTest
    @CsvSource({"2,2", "3,", "4,", "0,"})
    void onlyTheMostRecentlyRecordedFilesAreRead(int maxFiles, Integer read) throws Exception {
        for (int i = 0; i < 3; i++) file("ev" + i, i);

        SolHints h = limited(maxFiles, null, null);

        assertThat(names(h)).isEqualTo(read == null ? List.of("ev2", "ev1", "ev0") : List.of("ev2", "ev1"));
        assertThat(h.recordedFrom()).isEqualTo(read == null ? null : R0.plusSeconds(60));
    }

    @Test
    void filesOutsideTheWindowDontCount() throws Exception {
        for (int i = 0; i < 5; i++) file("ev" + i, i);

        SolHints h = limited(2, T0, T0.plusSeconds(60));
        assertThat(names(h)).containsExactly("ev1", "ev0");
        assertThat(h.recordedFrom()).isNull();

        h = limited(2, T0.plusSeconds(60), T0.plusSeconds(180));
        assertThat(names(h)).containsExactly("ev3", "ev2");
        assertThat(h.recordedFrom()).isEqualTo(R0.plusSeconds(120));
    }

    @Test
    void anotherTypesFilesDontCount() throws Exception {
        DuckDBTestSupport.createEntityTable(duckDB, "user");
        for (int i = 0; i < 3; i++) {
            DuckDBTestSupport.insertEntityRow(duckDB, "user", "u", 0, "login", "t", 0, i, T0, R0.plusSeconds(i), "k", "{}".getBytes());
            DuckDBTestSupport.flushInlinedData(duckDB);
        }
        file("ev0", 0);
        file("ev1", 1);

        assertThat(limited(2, null, null).recordedFrom()).isNull();
        assertThat(names(limited(2, null, null))).containsExactly("ev1", "ev0");
    }

    @Test
    void filesRecordedAtTheSameTimeAreAllRead() throws Exception {
        for (int i = 0; i < 4; i++) file("ev" + i, 0);

        SolHints h = limited(2, null, null);

        assertThat(names(h)).containsExactly("ev0", "ev1", "ev2", "ev3");
        assertThat(h.recordedFrom()).isEqualTo(R0);
    }

    @Test
    void messagesNotYetInAFileAreRead() throws Exception {
        for (int i = 0; i < 3; i++) file("ev" + i, i);
        row("e1", "inlined", "t", offset++, T0.plusSeconds(600), R0.plusSeconds(600), "{\"b\":1}");

        assertThat(names(limited(1, null, null))).containsExactly("inlined", "ev2");
    }

    @Test
    void withoutReadableStatisticsThereIsNoLimit() throws Exception {
        try (Connection plain = java.sql.DriverManager.getConnection("jdbc:duckdb:");
             StreamQueryExecutor noLake = new StreamQueryExecutor(plain, TIMEOUT, 1)) {
            assertThat(HintsCutoff.find(noLake, "lake.main.entity_order", null, null, 1,
                    com.joxette.timeline.Deadline.in(TIMEOUT))).isNull();
        }
    }

    @Test
    void aTypeWithoutATableHasNoEvents() throws Exception {
        when(config.findEntityType("fresh")).thenReturn(Optional.of(new EntityTypeConfig("fresh", 16, null)));
        assertThat(service(TIMEOUT, 1000).hints("fresh", null, null)).isEqualTo(new SolHints(200, List.of(), false));
    }

    @Test
    void onlyRealFailuresAreLogged() throws Exception {
        when(config.findEntityType("fresh")).thenReturn(Optional.of(new EntityTypeConfig("fresh", 16, null)));
        Logger logger = (Logger) LoggerFactory.getLogger(StreamQueryExecutor.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        logger.addAppender(logged);
        try {
            service(TIMEOUT, 1000).hints("fresh", null, null);
            assertThat(logged.list).isEmpty();

            try (Statement st = duckDB.createStatement()) {
                st.execute("ALTER TABLE lake.main.entity_order DROP COLUMN message_type");
            }
            assertThatThrownBy(() -> service(TIMEOUT, 1000).hints(TYPE, null, null))
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("failed");
            assertThat(logged.list).singleElement().extracting(ILoggingEvent::getLevel).isEqualTo(Level.WARN);
        } finally {
            logger.detachAppender(logged);
        }
    }

    @Test
    void aTimeoutIsUnavailable() throws Exception {
        bulk("view", 10, T0, R0);
        assertThatThrownBy(() -> service(Duration.ofNanos(1), 1000).hints(TYPE, null, null))
                .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("timed out");
    }

    @Test
    void aCancelledRequestEndsAsCancelled() throws Exception {
        bulk("view", 10, T0, R0);
        TimelineRequests requests = new TimelineRequests();
        UUID slow = UUID.randomUUID(), id = UUID.randomUUID();
        // the only slot is taken, so the hints wait in the queue
        CompletableFuture<Object> blocker = CompletableFuture.supplyAsync(() -> requests.run(slow, () -> executor.query(
                new SqlQuery("SELECT sum(hash(a.range * b.range)) FROM range(200000) a, range(200000) b", List.of()),
                rs -> null)));
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(requests.size()).isEqualTo(1));
        CompletableFuture<SolHints> pending = CompletableFuture.supplyAsync(() -> requests.run(id, () -> {
            try {
                return service(TIMEOUT, 1000).hints(TYPE, null, null);
            } catch (java.sql.SQLException e) {
                throw new AssertionError(e);
            }
        }));
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(requests.size()).isEqualTo(2));

        requests.cancel(id);

        assertThatThrownBy(() -> pending.orTimeout(5, TimeUnit.SECONDS).join())
                .isInstanceOf(CompletionException.class).cause().isInstanceOf(RequestCancelledException.class)
                .extracting("errorCode").hasToString("ERR_REQUEST_CANCELLED");
        assertThat(blocker).isNotDone();
        requests.cancel(slow);
    }
}
