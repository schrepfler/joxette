package com.joxette.reroute;

import com.joxette.config.JoxetteProperties;
import com.joxette.reroute.RerouteJob.RerouteError;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class RerouteJobRepositoryTest {

    static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");

    Connection conn;
    RerouteJobRepository repo;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new RerouteJobRepository(conn);
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    static RerouteJob job(String id, String topic, RerouteStatus status, Instant created) {
        return new RerouteJob(id, topic, T0, T0.plusSeconds(3600), false, Set.of("index", "messageTypes"),
                List.of("order", "payment"), status, "node-1", created, T0.plusSeconds(5), null,
                "{\"stamp\":\"abc\",\"versions\":{\"order\":3}}",
                new RerouteProgress(2, 100, 40, new RerouteProgress.Chunk(T0, T0.plusSeconds(60)),
                        new RerouteProgress.Segment(1, 3, T0, T0.plusSeconds(3600)), 90L),
                new RerouteCounts(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18),
                true, true, true, true, new RerouteError("lock-timeout", "gave up"));
    }

    @ParameterizedTest
    @EnumSource(RerouteStatus.class)
    void insertThenFindRoundTripsEveryField(RerouteStatus status) throws Exception {
        RerouteJob j = job("j1", "orders", status, T0);
        repo.insert(j);
        assertThat(repo.find("j1")).contains(j);
    }

    @Test
    void wholeTopicJobWithNullsRoundTrips() throws Exception {
        RerouteJob j = new RerouteJob("j2", "orders", null, null, true, Set.of("index"), List.of(), RerouteStatus.PENDING,
                null, T0, null, null, null, null, null, false, false, false, false, null);
        repo.insert(j);
        assertThat(repo.find("j2")).contains(j);
        assertThat(repo.find("missing")).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(RerouteStatus.class)
    void activeForSeesOnlyNonTerminalJobs(RerouteStatus status) throws Exception {
        repo.insert(job("j1", "orders", status, T0));
        repo.insert(job("j2", "other", RerouteStatus.RUNNING, T0));
        assertThat(repo.activeFor("orders").isPresent()).isEqualTo(!status.terminal());
        assertThat(repo.activeFor("nope")).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(RerouteStatus.class)
    void markRunningInterruptedMovesOnlyRunningStates(RerouteStatus status) throws Exception {
        repo.insert(job("j1", "orders", status, T0));
        int changed = repo.markRunningInterrupted();
        RerouteStatus expected = switch (status) {
            case WAITING_CONFIG, RUNNING, WAITING_LOCK, WAITING_SINK, REBUILDING_KNOWN_ENTITIES -> RerouteStatus.INTERRUPTED;
            case CANCELLING -> RerouteStatus.CANCELLED;
            default -> status;
        };
        assertThat(repo.find("j1").orElseThrow().status()).isEqualTo(expected);
        assertThat(changed).isEqualTo(expected == status ? 0 : 1);
    }

    /** Both startup UPDATEs mark known_entities stale for a job that applied chunks or was rebuilding the registry. */
    @ParameterizedTest
    @CsvSource({
            "RUNNING,0,false", "RUNNING,3,true", "WAITING_CONFIG,0,false", "WAITING_LOCK,2,true", "WAITING_SINK,0,false",
            "REBUILDING_KNOWN_ENTITIES,0,true", "REBUILDING_KNOWN_ENTITIES,5,true",
            "CANCELLING,0,false", "CANCELLING,4,true",
            "PENDING,4,false", "SUCCEEDED,4,false"})
    void markRunningInterruptedFlagsKnownEntitiesStale(RerouteStatus status, long chunksDone, boolean stale) throws Exception {
        RerouteJob j = job("j1", "orders", status, T0);
        repo.insert(new RerouteJob(j.id(), j.topic(), j.from(), j.to(), false, j.scope(), j.sourceTypes(), status, null,
                T0, null, null, null, new RerouteProgress(chunksDone, 100, 40, null, null, null), RerouteCounts.zero(),
                false, false, false, false, null));
        repo.markRunningInterrupted();
        assertThat(repo.find("j1").orElseThrow().knownEntitiesStale()).isEqualTo(stale);
    }

    @ParameterizedTest
    @EnumSource(RerouteStatus.class)
    void deleteTerminalOlderThanKeepsActiveJobs(RerouteStatus status) throws Exception {
        RerouteJob old = job("j1", "orders", status, T0);
        repo.insert(new RerouteJob(old.id(), old.topic(), old.from(), old.to(), old.wholeTopic(), old.scope(),
                old.sourceTypes(), status, old.node(), T0, T0, T0.plusSeconds(10), old.pinnedJson(), old.progress(),
                old.counts(), false, false, false, false, null));
        int deleted = repo.deleteTerminalOlderThan(T0.plus(1, ChronoUnit.DAYS));
        assertThat(deleted).isEqualTo(status.terminal() ? 1 : 0);
        assertThat(repo.find("j1").isPresent()).isEqualTo(!status.terminal());
    }

    @Test
    void deleteKeepsRecentTerminalJobs() throws Exception {
        repo.insert(job("j1", "orders", RerouteStatus.SUCCEEDED, T0.plus(2, ChronoUnit.DAYS)));
        assertThat(repo.deleteTerminalOlderThan(T0.plus(1, ChronoUnit.DAYS))).isZero();
    }

    @Test
    void listIsNewestFirstAndFilteredByTopic() throws Exception {
        repo.insert(job("a", "orders", RerouteStatus.SUCCEEDED, T0));
        repo.insert(job("b", "orders", RerouteStatus.FAILED, T0.plusSeconds(10)));
        repo.insert(job("c", "other", RerouteStatus.FAILED, T0.plusSeconds(20)));
        assertThat(repo.list("orders", 10)).extracting(RerouteJob::id).containsExactly("b", "a");
        assertThat(repo.list(null, 10)).extracting(RerouteJob::id).containsExactly("c", "b", "a");
        assertThat(repo.list(null, 2)).hasSize(2);
    }

    @Test
    void updateAndRequestCancel() throws Exception {
        RerouteJob j = job("j1", "orders", RerouteStatus.PENDING, T0);
        repo.insert(new RerouteJob(j.id(), j.topic(), j.from(), j.to(), false, j.scope(), j.sourceTypes(),
                RerouteStatus.PENDING, null, T0, null, null, j.pinnedJson(), null, null, false, false, false, false, null));
        repo.requestCancel("j1");
        assertThat(repo.find("j1").orElseThrow().cancelRequested()).isTrue();
        repo.update(j);
        assertThat(repo.find("j1")).contains(j);
    }

    @ParameterizedTest
    @CsvSource({"RUNNING, CANCELLING", "WAITING_LOCK, CANCELLING", "REBUILDING_KNOWN_ENTITIES, CANCELLING",
            "CANCELLED, CANCELLED", "SUCCEEDED, SUCCEEDED", "INTERRUPTED, CANCELLED"})
    void updateIfActiveKeepsCancellingUnlessTheWriteIsTerminal(RerouteStatus written, RerouteStatus stored)
            throws Exception {
        RerouteJob j = job("j1", "orders", RerouteStatus.RUNNING, T0);
        repo.insert(j);
        repo.transition("j1", Set.of(RerouteStatus.RUNNING), RerouteStatus.CANCELLING, null);
        assertThat(repo.updateIfActive(j.withStatus(written))).isTrue();
        assertThat(repo.find("j1").orElseThrow().status()).isEqualTo(stored);
    }

    @Test
    void progressLastAppliedRoundTrips() throws Exception {
        RerouteJob j = job("j1", "orders", RerouteStatus.RUNNING, T0);
        Position last = new Position(3, 42, T0.plusMillis(1_234));
        RerouteJob withLast = new RerouteJob(j.id(), j.topic(), j.from(), j.to(), j.wholeTopic(), j.scope(),
                j.sourceTypes(), j.status(), j.node(), j.createdAt(), j.startedAt(), j.finishedAt(), j.pinnedJson(),
                new RerouteProgress(1, 10, 2, null, null, null, last), j.counts(), true, true, true, true, j.error());
        repo.insert(withLast);
        assertThat(repo.find("j1").orElseThrow().progress().lastApplied()).isEqualTo(last);
    }

    @Test
    void updateWithAStaleJobKeepsARequestedCancel() throws Exception {
        RerouteJob stale = new RerouteJob("j1", "orders", T0, T0, false, Set.of("index"), List.of(), RerouteStatus.RUNNING,
                null, T0, null, null, null, null, null, false, false, false, false, null);
        repo.insert(stale);
        repo.requestCancel("j1");
        repo.update(stale);
        assertThat(repo.find("j1").orElseThrow().cancelRequested()).isTrue();
    }

    @Test
    void propertiesDefaults() {
        JoxetteProperties.Reroute r = new JoxetteProperties().getReroute();
        assertThat(r.getMaxWindow()).isEqualTo(Duration.ofDays(31));
        assertThat(r.getMaxWindowMessages()).isEqualTo(10_000_000L);
        assertThat(r.getTempMax().toGigabytes()).isEqualTo(4);
        assertThat(r.getChunkMessages()).isEqualTo(50_000);
        assertThat(r.getPauseMax()).isEqualTo(Duration.ofSeconds(2));
        assertThat(r.getPauseMinGap()).isEqualTo(Duration.ofSeconds(10));
        assertThat(r.getLockWait()).isEqualTo(Duration.ofMinutes(10));
        assertThat(r.getApplyEndWait()).isEqualTo(Duration.ofMinutes(10));
        assertThat(r.getConfigSyncTimeout()).isEqualTo(Duration.ofMinutes(2));
        assertThat(r.getMaxChunkAttempts()).isEqualTo(20);
        assertThat(r.getMaxEnqueueFailures()).isEqualTo(10);
        assertThat(r.getMaxConcurrent()).isEqualTo(1);
        assertThat(r.getHistoryDays()).isEqualTo(90);
    }
}
