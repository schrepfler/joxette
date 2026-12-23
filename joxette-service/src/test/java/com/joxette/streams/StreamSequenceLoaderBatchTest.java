package com.joxette.streams;

import com.joxette.config.JoxetteProperties;
import com.joxette.replay.CursorSigningKeyTestExtension;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.Order;
import com.joxette.replay.transform.TransformPipeline;
import com.joxette.sol.EntityRecordAdapter;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import com.sol.engine.SolEngine;
import com.sol.engine.SolFieldRefs;
import com.sol.engine.SolOperation;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.parser.SolParser;
import org.duckdb.DuckDBConnection;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link StreamSequenceLoader}'s batched pages against a real DuckLake: equal, entity by entity, to the per-entity
 * {@link EntityReplayService} ASC path (dedup OFFSET), and narrowed to the payload keys a plan names.
 */
@ExtendWith(CursorSigningKeyTestExtension.class)
class StreamSequenceLoaderBatchTest {

    private static final String TYPE = "order";
    private static final Instant T1 = Instant.parse("2024-05-01T10:00:00Z");
    private static final Instant R0 = Instant.parse("2024-05-01T12:00:00Z");
    private static final List<String> FIXTURE_IDS = List.of("e1", "e2", "e3", "e4", "e5", "e6", "e7");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final SolFieldPlan STATUS_ONLY = new SolFieldPlan(false, List.of("status"), Map.of());

    @TempDir Path dir;

    private Connection duckDB;
    private Connection executorBase;
    private StreamQueryExecutor executor;
    private EntityReplayService service;
    private StreamSequenceLoader loader;
    private long offset;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(duckDB);
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        try (Statement st = duckDB.createStatement()) {
            // few buckets, so the fixture's entities share some and spread over others
            st.execute("UPDATE entity_type_configs SET bucket_count = 4 WHERE entity_type = 'order'");
        }
        executorBase = ((DuckDBConnection) duckDB).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(30), 2);
        service = new EntityReplayService(DSL.using(duckDB, SQLDialect.DUCKDB), duckDB, new JoxetteProperties());
        loader = new StreamSequenceLoader(service, executor);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        duckDB.close();
    }

    private void row(String id, String type, String topic, int partition, long off, Instant ts, Instant recordedAt,
                     byte[] value) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, id, DuckDBTestSupport.bucketOf(duckDB, TYPE, id), type,
                topic, partition, off, ts, recordedAt, "k-" + id, value);
    }

    private void row(String id, String type, String topic, Instant ts) throws Exception {
        long off = offset++;
        row(id, type, topic, (int) (off % 2), off, ts, R0.plusMillis(off), ("{\"n\":" + off + "}").getBytes());
    }

    /** Seven entities, three events each, over two topics and two message types. */
    private void baseFixture() throws Exception {
        for (int i = 0; i < FIXTURE_IDS.size(); i++) {
            String id = FIXTURE_IDS.get(i);
            row(id, "A", "orders.events", T1.plusSeconds(i * 10L + 2));
            row(id, "B", "payments.events", T1.plusSeconds(i * 10L));
            row(id, "A", "payments.events", T1.plusSeconds(i * 10L + 5));
        }
    }

    private List<EntityRecord> reference(String id, LoadOptions o) throws Exception {
        List<EntityRecord> out = new ArrayList<>();
        service.streamEntityEvents(TYPE, id, o.from(), o.to(), out::add, TransformPipeline.IDENTITY, "", Order.ASC,
                null, null, o.messageTypes());
        return out;
    }

    // -------------------------------------------------------------------------
    // Equivalence with the per-entity replay query
    // -------------------------------------------------------------------------

    @FunctionalInterface
    interface Extra {
        void add(StreamSequenceLoaderBatchTest t) throws Exception;
    }

    static Stream<Arguments> equivalenceCases() {
        Extra none = t -> {};
        LoadOptions all = new LoadOptions(null, null, null);
        // window bounds land exactly on events: e2's B at T1+10 s and e4's A at T1+32 s
        LoadOptions window = new LoadOptions(T1.plusSeconds(10), T1.plusSeconds(32), null);
        LoadOptions typeA = new LoadOptions(null, null, List.of("A"));
        Extra duplicate = t -> {   // e1's first row again, recorded later: one copy, the later one
            t.row("e1", "A", "orders.events", 0, 0, T1.plusSeconds(2), R0.plusSeconds(60), "{\"n\":0,\"v\":2}".getBytes());
        };
        Extra sharedPosition = t -> {   // the same Kafka position routed to two entities: each keeps it
            t.row("e2", "A", "shared.events", 0, 1000, T1.plusSeconds(15), R0, "{}".getBytes());
            t.row("e3", "A", "shared.events", 0, 1000, T1.plusSeconds(15), R0, "{}".getBytes());
        };
        Extra ties = t -> {   // equal kafka_timestamp: recorded_at, then topic, partition, offset
            Instant ts = T1.plusSeconds(47);
            t.row("e5", "A", "z.events", 0, 7, ts, R0, "{}".getBytes());
            t.row("e5", "A", "a.events", 1, 9, ts, R0, "{}".getBytes());
            t.row("e5", "A", "a.events", 0, 9, ts, R0, "{}".getBytes());
            t.row("e5", "A", "a.events", 0, 8, ts, R0, "{}".getBytes());
            t.row("e5", "A", "m.events", 0, 1, ts, R0.minusSeconds(1), "{}".getBytes());
        };
        Consumer<Map<String, List<EntityRecord>>> noCheck = m -> {};
        return Stream.of(
                Arguments.of("no window", none, all, noCheck),
                Arguments.of("inclusive window", none, window, (Consumer<Map<String, List<EntityRecord>>>) m -> {
                    assertThat(m.get("e2")).extracting(EntityRecord::timestamp).first().isEqualTo(T1.plusSeconds(10));
                    assertThat(m.get("e4")).extracting(EntityRecord::timestamp).last().isEqualTo(T1.plusSeconds(32));
                    assertThat(m).doesNotContainKeys("e1", "e5", "e6", "e7");
                }),
                Arguments.of("message types", none, typeA, (Consumer<Map<String, List<EntityRecord>>>) m ->
                        m.values().forEach(rs -> assertThat(rs).extracting(EntityRecord::messageType).containsOnly("A"))),
                Arguments.of("at-least-once duplicate", duplicate, all, (Consumer<Map<String, List<EntityRecord>>>) m -> {
                    assertThat(m.get("e1")).hasSize(3);
                    assertThat(m.get("e1")).extracting(EntityRecord::recordedAt).contains(R0.plusSeconds(60));
                }),
                Arguments.of("position under two ids", sharedPosition, all, (Consumer<Map<String, List<EntityRecord>>>) m -> {
                    assertThat(m.get("e2")).extracting(EntityRecord::topic).contains("shared.events");
                    assertThat(m.get("e3")).extracting(EntityRecord::topic).contains("shared.events");
                }),
                Arguments.of("timestamp ties", ties, all, (Consumer<Map<String, List<EntityRecord>>>) m ->
                        assertThat(m.get("e5")).filteredOn(r -> r.timestamp().equals(T1.plusSeconds(47)))
                                .extracting(r -> r.topic() + "/" + r.partition() + "/" + r.offset())
                                .containsExactly("m.events/0/1", "a.events/0/8", "a.events/0/9", "a.events/1/9",
                                        "z.events/0/7")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("equivalenceCases")
    void loadEntitiesEqualsPerEntityReplay(String name, Extra extra, LoadOptions o,
                                           Consumer<Map<String, List<EntityRecord>>> check) throws Exception {
        baseFixture();
        extra.add(this);

        List<LoadedSequence> loaded = loader.loadEntities(TYPE, FIXTURE_IDS, o, SolFieldPlan.FULL);

        Map<String, List<EntityRecord>> expected = new LinkedHashMap<>();
        for (String id : FIXTURE_IDS) {
            List<EntityRecord> ref = reference(id, o);
            if (!ref.isEmpty()) expected.put(id, ref);
        }
        Map<String, List<EntityRecord>> actual = new LinkedHashMap<>();
        for (LoadedSequence s : loaded) {
            actual.put(s.entityId(), s.records());
            assertThat(s.ixDims()).hasSize(s.records().size()).allSatisfy(d -> assertThat(d).isEmpty());
        }
        assertThat(actual).containsExactlyEntriesOf(expected);
        check.accept(actual);
    }

    @Test
    void loadEntitiesKeepsTheRequestedOrderAndOmitsEntitiesWithoutEvents() throws Exception {
        baseFixture();

        List<LoadedSequence> loaded = loader.loadEntities(TYPE, List.of("e6", "nobody", "e2"),
                new LoadOptions(null, null, null), SolFieldPlan.FULL);

        assertThat(loaded).extracting(LoadedSequence::entityId).containsExactly("e6", "e2");
    }

    @Test
    void loadIsTheFullSingleEntityLoad() throws Exception {
        baseFixture();
        LoadOptions o = new LoadOptions(null, null, null);

        assertThat(loader.load(TYPE, "e3", o)).isEqualTo(reference("e3", o));
    }

    // -------------------------------------------------------------------------
    // Pages
    // -------------------------------------------------------------------------

    private static final LoadOptions HOUR = new LoadOptions(T1, T1.plusSeconds(3600), null);

    private List<String> pagedFixture() throws Exception {
        List<String> ids = IntStream.range(0, 250).mapToObj(i -> "p%03d".formatted(i)).toList();
        duckDB.setAutoCommit(false);
        for (int i = 0; i < ids.size(); i++) {
            row(ids.get(i), "A", "orders.events", T1.plusSeconds(i));
        }
        // events only outside the window: on no page, not counted
        row("p100x", "A", "orders.events", T1.minusSeconds(60));
        row("p100x", "A", "orders.events", T1.plusSeconds(7200));
        duckDB.commit();
        duckDB.setAutoCommit(true);
        return ids;
    }

    @Test
    void pagesHoldWholeEntitiesInIdOrder() throws Exception {
        List<String> ids = pagedFixture();

        List<SequencePage> pages = new ArrayList<>();
        String after = null;
        do {
            SequencePage p = loader.loadPage(TYPE, HOUR, SolFieldPlan.FULL, after, 100);
            pages.add(p);
            after = p.lastEntityId();
        } while (pages.getLast().hasMore());

        assertThat(pages).extracting(p -> p.sequences().size()).containsExactly(100, 100, 50);
        assertThat(pages).extracting(SequencePage::hasMore).containsExactly(true, true, false);
        List<String> seen = pages.stream().flatMap(p -> p.sequences().stream()).map(LoadedSequence::entityId).toList();
        assertThat(seen).containsExactlyElementsOf(ids);
        assertThat(new HashSet<>(seen)).hasSize(250);
        assertThat(pages).allSatisfy(p -> assertThat(p.lastEntityId())
                .isEqualTo(p.sequences().getLast().entityId()));
        assertThat(pages).flatExtracting(SequencePage::sequences)
                .allSatisfy(s -> assertThat(s.records()).hasSize(1));
    }

    @Test
    void aSamplePagesEveryEntityOnceInItsOwnOrder() throws Exception {
        List<String> ids = pagedFixture();
        List<List<String>> orders = new ArrayList<>();
        for (int sample : new int[] {1, 1, 2}) {
            LoadOptions o = new LoadOptions(HOUR.from(), HOUR.to(), null, sample);
            List<String> seen = new ArrayList<>();
            SequencePage p = null;
            do {
                p = loader.loadPage(TYPE, o, SolFieldPlan.FULL, p == null ? null : p.lastEntityId(), 100);
                p.sequences().forEach(s -> seen.add(s.entityId()));
                assertThat(p.lastEntityId()).isEqualTo(seen.getLast());
            } while (p.hasMore());
            assertThat(seen).containsExactlyInAnyOrderElementsOf(ids).isSortedAccordingTo(o.pageOrder());
            orders.add(seen);
        }
        assertThat(orders.get(0)).isEqualTo(orders.get(1)).isNotEqualTo(orders.get(2)).isNotEqualTo(ids);
    }

    @Test
    void countEntitiesCountsOnlyEntitiesWithEventsInTheWindow() throws Exception {
        pagedFixture();

        assertThat(loader.countEntities(TYPE, HOUR)).isEqualTo(250);
        assertThat(loader.countEntities(TYPE, new LoadOptions(null, null, null))).isEqualTo(251);
        assertThat(loader.countEntities(TYPE, new LoadOptions(null, null, List.of("B")))).isZero();
    }

    @Test
    void missingTableGivesAnEmptyPageAndZeroCount() {
        assertThat(loader.loadPage("nosuch", HOUR, SolFieldPlan.FULL, null, 100))
                .isEqualTo(new SequencePage(List.of(), null, false));
        assertThat(loader.countEntities("nosuch", HOUR)).isZero();
    }

    // -------------------------------------------------------------------------
    // Narrow payloads
    // -------------------------------------------------------------------------

    private EntityRecord single(SolFieldPlan plan) {
        List<LoadedSequence> loaded = loader.loadEntities(TYPE, List.of("n1"), new LoadOptions(null, null, null), plan);
        assertThat(loaded).hasSize(1);
        assertThat(loaded.getFirst().records()).hasSize(1);
        return loaded.getFirst().records().getFirst();
    }

    private static Map<String, Object> decoded(EntityRecord r) {
        return JSON.readValue(Base64.getUrlDecoder().decode(r.value()), new TypeReference<Map<String, Object>>() {});
    }

    static Stream<Arguments> objectPayloads() {
        Map<String, Object> nullStatus = new LinkedHashMap<>();
        nullStatus.put("status", null);
        return Stream.of(
                Arguments.of("{\"status\":\"open\",\"amount\":99.50,\"lines\":[1,2]}", Map.of("status", "open")),
                Arguments.of("{\"status\":{\"code\":3,\"at\":[\"x\"]},\"other\":true}",
                        Map.of("status", Map.of("code", 3, "at", List.of("x")))),
                Arguments.of("{\"status\":null,\"other\":1}", nullStatus),
                Arguments.of("{\"other\":1}", Map.of()));
    }

    @ParameterizedTest
    @MethodSource("objectPayloads")
    void narrowPlanKeepsOnlyTheNamedKeysOfAnObject(String payload, Map<String, Object> expected) throws Exception {
        row("n1", "A", "orders.events", 0, 1, T1, R0, payload.getBytes(StandardCharsets.UTF_8));

        assertThat(decoded(single(STATUS_ONLY))).containsExactlyInAnyOrderEntriesOf(expected);
    }

    static Stream<Arguments> otherPayloads() {
        return Stream.of(
                Arguments.of("object", true, utf8("{\"status\":\"open\",\"amount\":1}")),
                Arguments.of("array", false, utf8("[{\"status\":\"open\"}]")),
                Arguments.of("scalar", false, utf8("42")),
                Arguments.of("invalid UTF-8", false, new byte[] {(byte) 0xFF, (byte) 0xFE, '{', '}'}),
                Arguments.of("empty", false, new byte[0]),
                Arguments.of("malformed JSON", false, utf8("{\"status\":")),
                // accepted by DuckDB's JSON reader beyond strict JSON; the adapter reads them too
                Arguments.of("NaN elsewhere", true, utf8("{\"status\":\"open\",\"score\":NaN}")),
                Arguments.of("NaN status", true, utf8("{\"status\":NaN,\"a\":1}")),
                Arguments.of("Infinity", true, utf8("{\"status\":-Infinity,\"a\":Infinity}")),
                Arguments.of("trailing commas", true, utf8("{\"status\":[1,2,],\"a\":1,}")),
                // accepted by DuckDB only (lower case): both loads see the raw value
                Arguments.of("lower-case nan", false, utf8("{\"status\":nan,\"a\":1}")),
                Arguments.of("lower-case inf", false, utf8("{\"status\":[inf],\"a\":1}")));
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("otherPayloads")
    void narrowPlanAdaptsLikeTheFullPayloadForTheNamedKeys(String name, boolean narrowed, byte[] payload) throws Exception {
        row("n1", "A", "orders.events", 0, 1, T1, R0, payload);
        EntityRecord full = single(SolFieldPlan.FULL);
        EntityRecord narrow = single(STATUS_ONLY);

        Event fullEvent = EntityRecordAdapter.toSequence("n1", List.of(full)).events().getFirst();
        Event narrowEvent = EntityRecordAdapter.toSequence("n1", List.of(narrow)).events().getFirst();

        Set<String> referenced = new HashSet<>(Event.RESERVED_DIMS);
        referenced.add("status");
        referenced.add("value_raw");
        for (String dim : referenced) {
            assertThat(narrowEvent.dims().get(dim)).as(dim).isEqualTo(fullEvent.dims().get(dim));
        }
        assertThat(narrowEvent.name()).isEqualTo(fullEvent.name());
        assertThat(narrowEvent.ts()).isEqualTo(fullEvent.ts());
        if (narrowed) assertThat(narrow.value()).isNotEqualTo(full.value());
        else assertThat(narrow).isEqualTo(full);
    }

    static Stream<Arguments> nestedPayloads() {
        return Stream.of(
                Arguments.of("object", "{\"address\":{\"city\":\"X\",\"zip\":1},\"other\":1}", "X", null),
                Arguments.of("list", "{\"address\":[{\"city\":\"Y\"}],\"other\":1}", null, "Y"),
                Arguments.of("text", "{\"address\":\"X\",\"other\":1}", null, null),
                Arguments.of("without the key", "{\"city\":\"X\",\"other\":1}", null, null));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nestedPayloads")
    void nestedFieldsReadTheSameFromAPreviewAndAReplayLoad(String name, String payload, Object city, Object firstCity)
            throws Exception {
        row("n1", "A", "orders.events", 0, 1, T1, R0, utf8(payload));
        List<SolOperation> ops = SolParser.parse(
                "match A(A)\nset city = A[0].address.city\nset first = A[0].address[0].city");
        SolFieldPlan preview = SolFieldPlan.forPreview(SolFieldRefs.of(ops), Map.of());
        assertThat(preview.fullPayload()).isFalse();
        assertThat(preview.payloadKeys()).containsExactly("address");

        for (SolFieldPlan plan : List.of(preview, SolFieldPlan.forReplay(SolFieldRefs.of(ops), Map.of()))) {
            List<LoadedSequence> page = loader.loadPage(TYPE, HOUR, plan, null, 100).sequences();
            assertThat(page).hasSize(1);
            Sequence result = SolEngine.execute(ops,
                    EntityRecordAdapter.toSequence("n1", page.getFirst().records())).sequence();
            assertThat(result.dim("city")).as(plan.key()).isEqualTo(city);
            assertThat(result.dim("first")).as(plan.key()).isEqualTo(firstCity);
        }
    }

    @Test
    void narrowPlanKeepsANullValueNull() throws Exception {
        row("n1", "A", "orders.events", 0, 1, T1, R0, null);

        assertThat(single(STATUS_ONLY).value()).isNull();
    }

    // -------------------------------------------------------------------------
    // Replay loads: retries and budgets
    // -------------------------------------------------------------------------

    /** Runs statements on the real executor, failing the first {@code failures} with {@code error}. */
    private final class Flaky implements StreamSequenceLoader.Statements {
        final List<Duration> budgets = new ArrayList<>();
        final RuntimeException error;
        int failures;

        Flaky(int failures, RuntimeException error) {
            this.failures = failures;
            this.error = error;
        }

        @Override
        public <T> T run(SqlQuery q, StreamQueryExecutor.RowMapper<T> mapper, Duration budget) {
            budgets.add(budget);
            if (failures > 0) {
                failures--;
                throw error;
            }
            return budget == null ? executor.query(q, mapper)
                    : executor.query(q, mapper, Deadline.in(budget), new CancelToken());
        }
    }

    private static RuntimeException failure(String message) {
        return UpstreamUnavailableException.database("stream query failed", new SQLException(message));
    }

    private final List<Long> backoffs = new ArrayList<>();

    private StreamSequenceLoader loaderWith(Flaky statements) {
        return new StreamSequenceLoader(service, statements, backoffs::add);
    }

    @Test
    void aTransientObjectStoreErrorIsRetried() throws Exception {
        baseFixture();
        LoadOptions o = new LoadOptions(null, null, null);
        Flaky flaky = new Flaky(2, failure("IO Error: Connection error for HTTP GET to 's3://b/f.parquet'"));

        assertThat(loaderWith(flaky).load(TYPE, "e3", o)).isEqualTo(reference("e3", o));
        assertThat(backoffs).containsExactly(500L, 1000L);
    }

    @Test
    void retriesStopAfterTheObjectStoreBudget() {
        Flaky flaky = new Flaky(10, failure("IO Error: Timeout was reached"));

        assertThatThrownBy(() -> loaderWith(flaky).loadEntities(TYPE, List.of("e1"), new LoadOptions(null, null, null),
                SolFieldPlan.FULL)).isInstanceOf(UpstreamUnavailableException.class);
        assertThat(flaky.budgets).hasSize(4);
        assertThat(backoffs).containsExactly(500L, 1000L, 2000L);
    }

    @Test
    void aNonTransientErrorIsNotRetried() {
        Flaky flaky = new Flaky(1, failure("Binder Error: Referenced column \"nope\" not found"));

        assertThatThrownBy(() -> loaderWith(flaky).load(TYPE, "e1", new LoadOptions(null, null, null)))
                .isSameAs(flaky.error);
        assertThat(flaky.budgets).hasSize(1);
        assertThat(backoffs).isEmpty();
    }

    @Test
    void aReplayLoadIsOneStatementWithAFiveMinuteBudget() throws Exception {
        baseFixture();
        Flaky flaky = new Flaky(0, null);
        StreamSequenceLoader l = loaderWith(flaky);
        LoadOptions o = new LoadOptions(null, null, null);
        l.load(TYPE, "e1", o);   // learns the bucket count (4, not the default 256)
        flaky.budgets.clear();

        assertThat(l.load(TYPE, "e2", o)).isEqualTo(reference("e2", o));
        assertThat(flaky.budgets).containsExactly(Duration.ofMinutes(5));
    }

    @Test
    void aPreviewLoadKeepsTheExecutorBudget() throws Exception {
        baseFixture();
        Flaky flaky = new Flaky(0, null);

        loaderWith(flaky).loadEntities(TYPE, List.of("e1", "e2"), new LoadOptions(null, null, null), SolFieldPlan.FULL);

        assertThat(flaky.budgets).isNotEmpty().containsOnlyNulls();
    }

    /** Stream replay loads run on their own executor (solReplayQueryExecutor); preview loads never touch it. */
    @Test
    void replayLoadsUseTheReplayStatementsAndPreviewLoadsThePreviewOnes() throws Exception {
        baseFixture();
        Flaky preview = new Flaky(0, null);
        Flaky replay = new Flaky(0, null);
        StreamSequenceLoader l = new StreamSequenceLoader(service, preview, replay, backoffs::add, null, null);
        LoadOptions o = new LoadOptions(null, null, null);

        assertThat(l.load(TYPE, "e1", o)).isEqualTo(reference("e1", o));
        l.load(TYPE, "e2", o, SolFieldPlan.FULL);
        assertThat(preview.budgets).isEmpty();
        assertThat(replay.budgets).isNotEmpty();

        replay.budgets.clear();
        l.loadPage(TYPE, o, SolFieldPlan.FULL, null, 100);
        l.loadEntities(TYPE, List.of("e1"), o, SolFieldPlan.FULL);
        l.countEntities(TYPE, o);
        assertThat(replay.budgets).isEmpty();
        assertThat(preview.budgets).isNotEmpty();
    }

    @Test
    void aChangedBucketCountIsPickedUp() throws Exception {
        baseFixture();
        Flaky flaky = new Flaky(0, null);
        StreamSequenceLoader l = loaderWith(flaky);
        LoadOptions o = new LoadOptions(null, null, null);
        l.load(TYPE, "e1", o);
        try (Statement st = duckDB.createStatement()) {
            st.execute("UPDATE entity_type_configs SET bucket_count = 7 WHERE entity_type = 'order'");
        }
        row("e1", "A", "orders.events", 0, 500, T1.plusSeconds(1), R0, "{}".getBytes());   // under the new count

        assertThat(l.load(TYPE, "e1", o)).isEqualTo(reference("e1", o));
    }
}
