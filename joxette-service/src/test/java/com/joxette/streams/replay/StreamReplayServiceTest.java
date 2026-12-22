package com.joxette.streams.replay;

import com.joxette.api.error.ValidationException;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.CursorSigningKeyTestExtension;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.FieldSubstitution;
import com.joxette.replay.FlowReplayEngine;
import com.joxette.replay.PartitionStrategy;
import com.joxette.replay.ReplayOutputMode;
import com.joxette.replay.ReplayProgress;
import com.joxette.replay.ReplayTransformConfig;
import com.joxette.replay.SolOutput;
import com.joxette.replay.sink.RecordSink;
import com.joxette.replay.transform.Predicate;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.replay.transform.TransformStep;
import com.joxette.replay.transform.steps.FilterDropStep;
import com.joxette.replay.transform.steps.SetConstantStep;
import com.joxette.streams.StreamDefinition;
import com.joxette.streams.StreamDefinition.SourceOptions;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.replay.SolSegments;
import com.joxette.sol.EntityRecordAdapter;
import com.sol.engine.SolEngine;
import com.sol.parser.SolParamException;
import com.sol.parser.SolProgram.ParamDecl;
import com.sol.parser.SolParser;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.node.StringNode;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@ExtendWith(CursorSigningKeyTestExtension.class)
class StreamReplayServiceTest {

    private static final String TYPE = "order";
    private static final Instant T0 = Instant.parse("2025-03-01T10:00:00Z");
    private static final String PACED = "match A(a) >> B(b)\nset B.pace = 1s";

    private Connection duckDB;
    private CapturingSink sink;
    private StreamReplayService service;
    private StreamSequenceLoader loader;
    private long offset;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        EntityReplayService entities = new EntityReplayService(DSL.using(duckDB, SQLDialect.DUCKDB), duckDB,
                new com.joxette.config.JoxetteProperties());
        sink = new CapturingSink();
        FlowReplayEngine engine = new FlowReplayEngine(null, null, sink, t -> 1);
        loader = new StreamSequenceLoader(entities);
        service = new StreamReplayService(loader, entities,
                new ReplayMetadataInjector(), () -> engine);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    // -------------------------------------------------------------------------
    // Fixtures
    // -------------------------------------------------------------------------

    private void row(String id, String type, Instant ts) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, id, DuckDBTestSupport.bucketOf(duckDB, TYPE, id), type,
                "orders.events", 0, offset++, ts, Instant.now(), id,
                "{\"env\":\"orig\"}".getBytes(StandardCharsets.UTF_8));
    }

    private static StreamDefinition def(String entityId, SourceOptions source, String sol, SolOutput solOutput,
                                        List<TransformStep> transform, ReplayOutputMode output) {
        return new StreamDefinition("s", "S", TYPE, entityId, source, sol, solOutput,
                transform == null ? List.of() : transform, output, null, T0, T0);
    }

    private static StreamDefinition def(String entityId, String sol) {
        return def(entityId, null, sol, null, null, null);
    }

    private static StreamReplayRequest req(String entityId, Instant from, Instant to,
                                           ReplayTransformConfig transforms, Map<String, Object> params) {
        return new StreamReplayRequest("target", null, PartitionStrategy.DEFAULT, transforms,
                from, to, entityId, params);
    }

    private static StreamReplayRequest req(String entityId) {
        return req(entityId, null, null, null, null);
    }

    /** Records sleep targets relative to the start; never actually sleeps. */
    static final class FakeClock implements ReplayClock {
        final List<Duration> sleeps = new ArrayList<>();

        public long nanoTime() {
            return 0;
        }

        public void sleepUntil(long nanos) {
            sleeps.add(Duration.ofNanos(nanos));
        }
    }

    record Sent(String topic, Integer partition, EntityRecord record) {
        String type() {
            return record.messageType();
        }

        String json() {
            return new String(Base64.getUrlDecoder().decode(record.value()), StandardCharsets.UTF_8);
        }
    }

    static final class CapturingSink implements RecordSink {
        final List<Sent> sent = new CopyOnWriteArrayList<>();

        public SendResult send(String targetTopic, CassetteRecord record) {
            throw new UnsupportedOperationException();
        }

        public SendResult send(String targetTopic, EntityRecord record) {
            return send(targetTopic, null, record);
        }

        public SendResult send(String targetTopic, Integer partition, EntityRecord record) {
            sent.add(new Sent(targetTopic, partition, record));
            return new SendResult(targetTopic, 0, sent.size(), record.timestamp());
        }
    }

    private List<ReplayProgress> run(StreamDefinition d, StreamReplayRequest r, ReplayClock clock) throws Exception {
        List<ReplayProgress> progress = new ArrayList<>();
        service.run(d, r, 1.0, clock, progress::add);
        return progress;
    }

    // -------------------------------------------------------------------------
    // Behaviour
    // -------------------------------------------------------------------------

    @Test
    void singleEntityFollowsThePace() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(60));
        FakeClock clock = new FakeClock();

        List<ReplayProgress> progress = run(def("e1", PACED), req(null), clock);

        assertThat(clock.sleeps).containsExactly(Duration.ZERO, Duration.ofSeconds(1));
        assertThat(sink.sent).extracting(Sent::type).containsExactly("a", "b");
        assertThat(sink.sent).extracting(Sent::topic).containsOnly("target");
        assertThat(progress.getLast().status()).isEqualTo("completed");
        assertThat(progress.getLast().sentCount()).isEqualTo(2);
    }

    @Test
    void syntheticPaceCountsLikeInThePreview() throws Exception {
        // P is synthetic (no record): it is not sent, but its pace still delays b, exactly as the
        // preview (SolSegments.compute) times it.
        // After the replace, tag A covers [a, pause]; A[1] is the synthetic pause.
        String sol = "match A(a) >> B(b)\nreplace A with A >> P(pause)\nset A[1].pace = 5s";
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(60));
        FakeClock clock = new FakeClock();

        run(def("e1", sol), req(null), clock);

        assertThat(sink.sent).extracting(Sent::type).containsExactly("a", "b");
        assertThat(clock.sleeps).containsExactly(Duration.ZERO, Duration.ofSeconds(65));

        List<EntityRecord> records = loader.load(TYPE, "e1", StreamSequenceLoader.LoadOptions.of(null, null, null));
        var ops = SolParser.parse(sol);
        var result = SolEngine.execute(ops, EntityRecordAdapter.toSequence("e1", records));
        var timed = SolSegments.compute(records, result, SolSegments.patternOf(ops.get(result.matchOperation())), 1.0);
        assertThat(Duration.ofMillis(timed.replayedTotalMs())).isEqualTo(clock.sleeps.getLast());
    }

    @Test
    void restampUsesTheSchedule() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(60));
        Instant before = Instant.now();

        run(def(null, PACED), req("e1", null, null, new ReplayTransformConfig(true, List.of()), null),
                new FakeClock());

        Instant after = Instant.now();
        assertThat(sink.sent).hasSize(2);
        Instant first = sink.sent.get(0).record().timestamp();
        assertThat(first).isBetween(before, after);
        assertThat(sink.sent.get(1).record().timestamp()).isEqualTo(first.plusSeconds(1));
    }

    @Test
    void unmatchedEntitiesSendNothing() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(5));
        row("e2", "a", T0.plusSeconds(1));
        row("e2", "c", T0.plusSeconds(2));

        run(def(null, "match A(a) >> B(b)\nfilter MATCHED"),
                req(null, T0, T0.plusSeconds(3600), null, null), new FakeClock());

        assertThat(sink.sent).extracting(s -> s.record().entityId()).containsOnly("e1");
        assertThat(sink.sent).extracting(Sent::type).containsExactly("a", "b");
    }

    @Test
    void typeWideMergesSessionsInScheduledOrder() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(10));
        row("e2", "a", T0.plusSeconds(4));
        FakeClock clock = new FakeClock();

        run(def(null, null), req(null, T0, T0.plusSeconds(3600), null, null), clock);

        assertThat(sink.sent).extracting(s -> s.record().entityId() + ":" + s.type())
                .containsExactly("e1:a", "e2:a", "e1:b");
        assertThat(clock.sleeps).containsExactly(Duration.ZERO, Duration.ofSeconds(4), Duration.ofSeconds(10));
    }

    @Test
    void typeWideStartsAtTheEarliestSessionNotTheWindowStart() throws Exception {
        // Window Dec 1-31, data from Dec 15: the idle 14 days are not waited out.
        Instant dec1 = Instant.parse("2025-12-01T00:00:00Z");
        Instant dec15 = Instant.parse("2025-12-15T00:00:00Z");
        row("e1", "a", dec15);
        row("e1", "b", dec15.plusSeconds(10));
        row("e2", "a", dec15.plusSeconds(4));
        StreamReplayRequest r = req(null, dec1, dec1.plus(Duration.ofDays(30)), null, null);
        FakeClock clock = new FakeClock();

        run(def(null, null), r, clock);
        var e = service.estimate(def(null, null), r, 1.0);

        assertThat(clock.sleeps).containsExactly(Duration.ZERO, Duration.ofSeconds(4), Duration.ofSeconds(10));
        assertThat(e.replayedMs()).isEqualTo(10_000);
    }

    @Test
    void storedTransformRunsBeforeRequestTransforms() throws Exception {
        row("e1", "a", T0);
        List<TransformStep> stored = List.of(new SetConstantStep("$.value.env", StringNode.valueOf("a")));
        ReplayTransformConfig request = new ReplayTransformConfig(false,
                List.of(new FieldSubstitution("$.env", "b", null)));

        run(def("e1", null, null, null, stored, null), req(null, null, null, request, null), new FakeClock());

        assertThat(sink.sent).hasSize(1);
        assertThat(sink.sent.getFirst().json()).contains("\"env\":\"b\"");
    }

    @Test
    void storedTransformDroppingEverythingIsFine() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(1));
        List<TransformStep> dropAll = List.of(new FilterDropStep(
                new Predicate.Leaf("$.partition", Predicate.Operator.EQ, 0)));

        List<ReplayProgress> progress = run(def("e1", null, PACED, null, dropAll, null), req(null), new FakeClock());

        assertThat(sink.sent).isEmpty();
        assertThat(progress.getLast().status()).isEqualTo("completed");
        assertThat(progress.getLast().sentCount()).isZero();
    }

    static Stream<Arguments> rejected() {
        Instant to31 = T0.plus(Duration.ofDays(31));
        return Stream.of(
                Arguments.of("output state", def("e1", null, null, null, null, ReplayOutputMode.STATE),
                        req(null), 1.0, "output"),
                Arguments.of("output diff", def("e1", null, null, null, null, ReplayOutputMode.DIFF),
                        req(null), 1.0, "output"),
                Arguments.of("solOutput annotated", def("e1", null, PACED, SolOutput.ANNOTATED, null, null),
                        req(null), 1.0, "solOutput"),
                Arguments.of("lastN", def("e1", new SourceOptions(null, null, null, 5, null), null, null, null, null),
                        req(null), 1.0, "source.lastN"),
                Arguments.of("dedup value", def("e1",
                                new SourceOptions(null, null, null, null, DedupPolicy.VALUE), null, null, null, null),
                        req(null), 1.0, "source.dedup"),
                Arguments.of("type-wide without a window", def(null, null), req(null), 1.0, "from"),
                Arguments.of("type-wide without an upper bound", def(null, null),
                        req(null, T0, null, null, null), 1.0, "to"),
                Arguments.of("type-wide window over 31 days", def(null, null),
                        req(null, T0, to31.plusSeconds(1), null, null), 1.0, "to"),
                Arguments.of("stream window over 31 days", def(null,
                                new SourceOptions(null, T0, to31.plusSeconds(1), null, null), null, null, null, null),
                        req(null), 1.0, "to"),
                Arguments.of("speed zero", def("e1", null), req(null), 0.0, "speed"),
                Arguments.of("speed negative", def("e1", null), req(null), -1.0, "speed"),
                Arguments.of("entityId differs from the stream's", def("e1", null), req("e2"), 1.0, "entityId"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rejected")
    void rejects(String name, StreamDefinition d, StreamReplayRequest r, double speed, String field) {
        assertThatThrownBy(() -> service.run(d, r, speed, new FakeClock(), p -> {}))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors()).extracting(m -> m.get("field")).containsExactly(field));
        assertThat(sink.sent).isEmpty();
    }

    // -------------------------------------------------------------------------
    // Estimate
    // -------------------------------------------------------------------------

    @Test
    void estimateCountsTheWindowAndSchedulesTheSample() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(10));
        row("e2", "a", T0.plusSeconds(4));
        row("e3", "c", T0.plusSeconds(5));
        StreamDefinition d = def(null, null, "match A(a) >> B(b)\nset B.pace = 1s\nfilter MATCHED",
                null, null, null);
        StreamReplayRequest r = req(null, T0, T0.plusSeconds(3600), null, null);
        FakeClock clock = new FakeClock();
        run(d, r, clock);

        StreamReplayService.ReplayEstimate e = service.estimate(d, r, 1.0);

        assertThat(e.entities()).isEqualTo(3);
        assertThat(e.messages()).isEqualTo(4);
        assertThat(e.sampled()).isFalse();
        assertThat(e.sampledEntities()).isEqualTo(3);
        assertThat(e.sampledMatched()).isEqualTo(1);
        assertThat(e.replayedMs()).isEqualTo(clock.sleeps.getLast().toMillis());
    }

    @Test
    void estimateOfASingleEntity() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(60));

        var e = service.estimate(def("e1", PACED), req(null), 1.0);

        assertThat(e).isEqualTo(new StreamReplayService.ReplayEstimate(1, 2, 1, 1, 1000, false));
    }

    @Test
    void estimateSamplesAtMost500Sessions() throws Exception {
        for (int i = 0; i < 501; i++) {
            row(String.format("e%03d", i), "a", T0.plusSeconds(i));
        }

        var e = service.estimate(def(null, null), req(null, T0, T0.plusSeconds(3600), null, null), 1.0);

        assertThat(e.entities()).isEqualTo(501);
        assertThat(e.sampled()).isTrue();
        assertThat(e.sampledEntities()).isEqualTo(500);
        assertThat(e.replayedMs()).isEqualTo(499_000);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rejected")
    void estimateValidatesLikeTheReplay(String name, StreamDefinition d, StreamReplayRequest r, double speed,
                                        String field) {
        assertThatThrownBy(() -> service.estimate(d, r, speed))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors()).extracting(m -> m.get("field")).containsExactly(field));
    }

    @Test
    void windowOfExactly31DaysIsAccepted() throws Exception {
        row("e1", "a", T0);
        run(def(null, null), req(null, T0, T0.plus(Duration.ofDays(31)), null, null), new FakeClock());
        assertThat(sink.sent).hasSize(1);
    }

    @Test
    void badParamsAreSolParamErrors() {
        StreamReplayRequest r = req(null, null, null, null, Map.of("nope", 1));
        assertThatThrownBy(() -> service.run(def("e1", "param cap = 2s\n" + PACED), r, 1.0, new FakeClock(), p -> {}))
                .isInstanceOfSatisfying(SolParamException.class,
                        e -> assertThat(e.declared()).extracting(ParamDecl::name).containsExactly("cap"));
        assertThatThrownBy(() -> service.run(def("e1", null), r, 1.0, new FakeClock(), p -> {}))
                .isInstanceOfSatisfying(SolParamException.class, e -> assertThat(e.declared()).isEmpty());
    }

    @Test
    void cancelStopsTheReplay() throws Exception {
        row("e1", "a", T0);
        row("e1", "b", T0.plusSeconds(3600));

        Thread vt = Thread.ofVirtual().start(() -> {
            try {
                service.run(def("e1", null), req(null), 1.0, ReplayClock.SYSTEM, p -> {});
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        await().atMost(5, SECONDS).untilAsserted(() -> assertThat(sink.sent).hasSize(1));
        vt.interrupt();

        await().atMost(2, SECONDS).until(() -> !vt.isAlive());
        assertThat(sink.sent).hasSize(1);
    }
}
