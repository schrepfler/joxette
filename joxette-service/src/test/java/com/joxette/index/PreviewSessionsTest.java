package com.joxette.index;

import com.joxette.timeline.CancelToken;
import com.joxette.timeline.QueryCancelledException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class PreviewSessionsTest {

    /** Virtual threads: the blocked samplers never starve a small common pool. */
    final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

    @AfterEach
    void closePool() {
        pool.shutdownNow();
    }

    <T> CompletableFuture<T> async(Supplier<T> s) {
        return CompletableFuture.supplyAsync(s, pool);
    }

    static PreviewSampleCache.Entry entry(String spec) {
        return new PreviewSampleCache.Entry(spec + "-id", "feed", "general", spec,
                new PreviewSampler.Sample(List.of(), false, null, "general", Instant.EPOCH), 0, 0);
    }

    @Test
    void aNewerEvaluationCancelsTheOlderOneOfTheSameSessionOnly() {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CancelToken first = sessions.beginEvaluation("s1");
        CancelToken other = sessions.beginEvaluation("s2");
        CancelToken second = sessions.beginEvaluation("s1");
        assertThat(first.isCancelled()).isTrue();
        assertThat(second.isCancelled()).isFalse();
        assertThat(other.isCancelled()).isFalse();
        assertThat(sessions.beginEvaluation(null).isCancelled()).isFalse();
    }

    @Test
    void aRequestForTheSameSpecAttachesToTheInFlightSampling() throws Exception {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger samplings = new AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<CancelToken> samplingToken = new java.util.concurrent.atomic.AtomicReference<>();
        CompletableFuture<PreviewSampleCache.Entry> owner = async(() -> sessions.sample("s1", "A", t -> {
            samplings.incrementAndGet();
            samplingToken.set(t);
            started.countDown();
            awaitLatch(release);
            return entry("A");
        }));
        started.await(5, TimeUnit.SECONDS);
        CompletableFuture<PreviewSampleCache.Entry> attached = async(() -> sessions.sample("s1", "A", t -> {
            samplings.incrementAndGet();
            return entry("A2");
        }));
        await().atMost(Duration.ofSeconds(5)).until(() -> sessions.waiters("s1") == 1);   // attached before the release
        assertThat(samplingToken.get().isCancelled()).as("a same-spec request never cancels the sampling").isFalse();
        release.countDown();
        assertThat(attached.get(5, TimeUnit.SECONDS).id()).isEqualTo("A-id");
        assertThat(owner.get(5, TimeUnit.SECONDS).id()).isEqualTo("A-id");
        assertThat(samplings.get()).isEqualTo(1);
    }

    @Test
    void aRequestForAnotherSpecCancelsTheInFlightSampling() throws Exception {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Throwable> owner = async(() -> {
            try {
                sessions.sample("s1", "A", t -> {
                    started.countDown();
                    await().atMost(Duration.ofSeconds(5)).until(t::isCancelled);
                    throw new QueryCancelledException();
                });
                return null;
            } catch (Throwable e) {
                return e;
            }
        });
        started.await(5, TimeUnit.SECONDS);
        PreviewSampleCache.Entry b = sessions.sample("s1", "B", t -> entry("B"));
        assertThat(b.id()).isEqualTo("B-id");
        assertThat(owner.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
    }

    @Test
    void aFailedSamplingFailsTheAttachedRequestsToo() throws Exception {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Throwable> owner = async(() -> failure(() -> sessions.sample("s1", "A", t -> {
            started.countDown();
            awaitLatch(release);
            throw new AssertionError("boom");   // an Error, not a RuntimeException: still completes the shared sampling
        })));
        started.await(5, TimeUnit.SECONDS);
        CompletableFuture<Throwable> attached = async(() -> failure(() -> sessions.sample("s1", "A",
                t -> entry("A2"))));
        await().atMost(Duration.ofSeconds(5)).until(() -> sessions.waiters("s1") == 1);
        release.countDown();
        assertThat(owner.get(5, TimeUnit.SECONDS)).isInstanceOf(AssertionError.class).hasMessage("boom");
        assertThat(attached.get(5, TimeUnit.SECONDS)).isInstanceOf(AssertionError.class).hasMessage("boom");
        assertThat(sessions.sample("s1", "A", t -> entry("A")).id()).as("a finished sampling is not reused").isEqualTo("A-id");
    }

    private static Throwable failure(Runnable r) {
        try {
            r.run();
            return null;
        } catch (Throwable e) {
            return e;
        }
    }

    @Test
    void withoutASessionNothingIsSharedOrKept() {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        assertThat(sessions.sample(null, "A", t -> entry("A")).id()).isEqualTo("A-id");
        assertThat(sessions.size()).isZero();
    }

    @Test
    void theSessionMapIsCapped() {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        for (int i = 0; i < PreviewSessions.MAX_SESSIONS + 10; i++) sessions.beginEvaluation("s" + i);
        assertThat(sessions.size()).isEqualTo(PreviewSessions.MAX_SESSIONS);
    }

    @Test
    void idleSessionsAreForgotten() {
        PreviewSessionsTestClock clock = new PreviewSessionsTestClock();
        PreviewSessions sessions = new PreviewSessions(clock);
        sessions.beginEvaluation("s1");
        clock.now = clock.now.plus(PreviewSessions.IDLE).plusSeconds(1);
        sessions.beginEvaluation("s2");
        assertThat(sessions.size()).isEqualTo(1);
    }

    static final class PreviewSessionsTestClock extends Clock {
        Instant now = Instant.parse("2026-12-10T10:00:00Z");
        @Override public java.time.ZoneId getZone() { return java.time.ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
