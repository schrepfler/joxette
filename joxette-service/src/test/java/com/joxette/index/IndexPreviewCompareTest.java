package com.joxette.index;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IndexPreviewCompareTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.createEntityTable(conn, "fixture");
        general(1, "{\"fixtureId\":\"1\"}");   // stored under 1 and X (two copies): unchanged
        entity("1", 1);
        entity("X", 1);
        general(2, "{\"other\":\"z\"}");       // stored 3, draft finds none: lost
        entity("3", 2);
        general(3, "{\"fixtureId\":\"7\"}");   // stored 8, draft 7: changed
        entity("8", 3);
        general(4, "{\"fixtureId\":\"9\"}");   // nothing stored (quarantined or never matched): gained
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    void general(long offset, String value) throws Exception {
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, offset, T0.plusSeconds(offset), T0, "k",
                value.getBytes(StandardCharsets.UTF_8));
    }

    void entity(String id, long offset) throws Exception {
        DuckDBTestSupport.insertEntityRow(conn, "fixture", id, 0, null, "feed", 0, offset, T0.plusSeconds(offset), T0, "k",
                new byte[0]);
    }

    static IndexPreviewService.PreviewRequest latest(boolean compare) {
        return new IndexPreviewService.PreviewRequest(null, null, null, null, null, 500, "newest", null, compare, null);
    }

    @Test
    void compareCountsChangedGainedAndLost_andListsEveryStoredCopy() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", latest(true));

        assertThat(r.compare().status()).isEqualTo("ok");
        assertThat(r.compare().perType()).containsEntry("fixture", new IndexPreviewService.CompareTotals(1, 1, 1));
        Map<Long, IndexPreviewService.MessageResult> byOffset = new java.util.HashMap<>();
        r.messages().forEach(m -> byOffset.put(m.offset(), m));
        assertThat(byOffset.get(1L).stored().entities().get("fixture")).containsExactlyInAnyOrder("1", "X");
        assertThat(byOffset.get(4L).stored().entities().get("fixture")).isEmpty();
    }

    @Test
    void withoutTheFlagNothingIsCompared() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", latest(false));
        assertThat(r.compare()).isNull();
        assertThat(r.messages().getFirst().stored().entities()).isNull();
    }

    @Test
    void theComparisonIsComputedOncePerSample() throws Exception {
        IndexPreviewService.PreviewResponse first = service.preview("feed", latest(true));
        try (Statement st = conn.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_fixture");
        }
        IndexPreviewService.PreviewResponse again = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, null, null, first.sampleId(), true, null));
        assertThat(again.compare().perType()).isEqualTo(first.compare().perType());
    }

    @Test
    void aFailingLookupNeverFailsThePreview() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE lake.main.entity_fixture");
            st.execute("CREATE TABLE lake.main.entity_fixture (broken INTEGER)");   // no entity_id: the lookup errors
        }
        IndexPreviewService.PreviewResponse r = service.preview("feed", latest(true));
        assertThat(r.compare().status()).isEqualTo("unavailable");
        assertThat(r.compare().perType()).doesNotContainKey("fixture");
        assertThat(r.messages()).hasSize(4);
    }

    @Test
    void anExpiredDeadlineIsATimeout() {
        Deadline gone = new Deadline(System.nanoTime() - 1, Duration.ofMillis(1));
        PreviewCompare.Stored s = PreviewCompare.storedIds(executor, "fixture", "feed", List.of(new PreviewSampler.SampledMessage(
                new com.joxette.replay.KafkaMessage("feed", 0, 1, T0.toEpochMilli(), null, null, List.of()), null, null, true)),
                gone, new CancelToken());
        assertThat(s.status()).isEqualTo("timeout");
    }

    @Test
    void aSampleTakenWithoutCompareIsComparedOnItsFirstComparingRequest_andKeepsThatResult() throws Exception {
        IndexPreviewService.PreviewResponse first = service.preview("feed", latest(false));
        assertThat(first.compare()).isNull();
        IndexPreviewService.PreviewResponse compared = service.preview("feed", new IndexPreviewService.PreviewRequest(null,
                null, null, null, null, null, null, first.sampleId(), true, null));
        assertThat(compared.compare().perType()).containsEntry("fixture", new IndexPreviewService.CompareTotals(1, 1, 1));
        try (Statement st = conn.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_fixture");
        }
        IndexPreviewService.PreviewResponse again = service.preview("feed", new IndexPreviewService.PreviewRequest(null,
                null, null, null, null, null, null, first.sampleId(), true, null));
        assertThat(again.compare().perType()).isEqualTo(compared.compare().perType());
    }

    @Test
    void storedIdsOutsideTheSampleSpanOrOfAnotherTopicAreIgnored() {
        PreviewCompare.Stored s = PreviewCompare.storedIds(executor, "fixture", "feed", List.of(sampled(1), sampled(3)),
                Deadline.in(Duration.ofSeconds(5)), new CancelToken());
        assertThat(s.status()).isEqualTo("ok");
        assertThat(s.ids()).containsOnlyKeys(new PreviewSampler.Pos(0, 1), new PreviewSampler.Pos(0, 3));
        assertThat(s.ids().get(new PreviewSampler.Pos(0, 1))).containsExactlyInAnyOrder("1", "X");
        PreviewCompare.Stored other = PreviewCompare.storedIds(executor, "fixture", "elsewhere", List.of(sampled(1)),
                Deadline.in(Duration.ofSeconds(5)), new CancelToken());
        assertThat(other.ids()).isEmpty();
    }

    @Test
    void aTypeWithoutATableHasNothingStored() {
        PreviewCompare.Stored s = PreviewCompare.storedIds(executor, "market", "feed", List.of(sampled(1)),
                Deadline.in(Duration.ofSeconds(5)), new CancelToken());
        assertThat(s).isEqualTo(new PreviewCompare.Stored("ok", Map.of()));
    }

    @Test
    void aCancelledLookupIsNotAStatus() {
        CancelToken cancelled = new CancelToken();
        cancelled.cancel();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> PreviewCompare.storedIds(executor, "fixture", "feed",
                List.of(sampled(1)), Deadline.in(Duration.ofSeconds(5)), cancelled))
                .isInstanceOf(com.joxette.timeline.QueryCancelledException.class);
    }

    static PreviewSampler.SampledMessage sampled(long offset) {
        return new PreviewSampler.SampledMessage(new com.joxette.replay.KafkaMessage("feed", 0, offset,
                T0.plusSeconds(offset).toEpochMilli(), null, null, List.of()), null, null, true);
    }

    @Test
    void aTypeTheDraftEmptiesStillComparesSoItsStoredIdsShowAsLost() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null,
                Map.of("fixture", List.of()), null, null, null, 500, "newest", null, true, null));
        assertThat(r.compare().perType()).containsEntry("fixture", new IndexPreviewService.CompareTotals(0, 0, 3));
    }

    @Test
    void aSamplingCompareCancelledByANewerSpecDropsItsEntryAndAnswers409() throws Exception {
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        service.storedLookup((type, topic, messages, deadline, token) -> {
            if (calls.incrementAndGet() == 1) {
                started.countDown();
                while (!token.isCancelled()) Thread.onSpinWait();
                throw new com.joxette.timeline.QueryCancelledException();
            }
            return new PreviewCompare.Stored(PreviewCompare.OK, Map.of());
        });
        String session = java.util.UUID.randomUUID().toString();
        java.util.concurrent.CompletableFuture<IndexPreviewService.PreviewResponse> older =
                java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                    try {
                        return service.preview("feed", latest(true), session);
                    } catch (java.sql.SQLException e) {
                        throw new IllegalStateException(e);
                    }
                });
        assertThat(started.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        IndexPreviewService.PreviewResponse newer = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, 100, "newest", null, true, null), session);

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> older.get(5, java.util.concurrent.TimeUnit.SECONDS))
                .cause().isInstanceOfSatisfying(com.joxette.api.error.ConflictException.class,
                        e -> assertThat(e.reason()).isEqualTo("superseded"));
        assertThat(service.cachedSamples()).isEqualTo(1);   // only the newer request's sample
        assertThat(newer.compare().status()).isEqualTo("ok");
    }

    @Test
    void aSampleIdRequestWhoseDraftAddsATypeLooksUpOnlyThatType() throws Exception {
        List<String> looked = new java.util.concurrent.CopyOnWriteArrayList<>();
        service.storedLookup((type, topic, messages, deadline, token) -> {
            looked.add(type);
            return PreviewCompare.storedIds(executor, type, topic, messages, deadline, token);
        });
        IndexPreviewService.PreviewResponse first = service.preview("feed", latest(true));
        IndexPreviewService.PreviewResponse again = service.preview("feed", new IndexPreviewService.PreviewRequest(null,
                Map.of("market", List.of(new IndexPreviewService.PreviewMatcher(null, null, "value", "$.fixtureId"))), null,
                null, null, null, null, first.sampleId(), true, null));

        assertThat(looked).containsExactly("fixture", "market");
        assertThat(again.compare().perType()).containsEntry("fixture", first.compare().perType().get("fixture"))
                .containsEntry("market", new IndexPreviewService.CompareTotals(0, 3, 0));
    }
}
