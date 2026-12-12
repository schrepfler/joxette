package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.RequestCancelledException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class TimelineRequestsTest {

    final TimelineRequests requests = new TimelineRequests();

    Connection shared;
    Connection base;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        base = ((DuckDBConnection) shared).duplicate();
    }

    @AfterEach
    void tearDown() throws Exception {
        base.close();
        shared.close();
    }

    @Test
    void registerCancelClose() {
        UUID id = UUID.randomUUID();
        TimelineRequests.Registration reg = requests.register(id);
        assertThat(reg.registered()).isTrue();
        assertThat(requests.size()).isEqualTo(1);
        assertThat(reg.token().isCancelled()).isFalse();

        requests.cancel(id);
        assertThat(reg.token().isCancelled()).isTrue();

        reg.close();
        assertThat(requests.size()).isZero();
        reg.close();   // idempotent
        assertThat(requests.size()).isZero();
    }

    @Test
    void aDuplicateLiveIdIsAConflict() {
        UUID id = UUID.randomUUID();
        try (TimelineRequests.Registration first = requests.register(id)) {
            assertThatThrownBy(() -> requests.register(id)).isInstanceOf(ConflictException.class);
            assertThat(first.token().isCancelled()).isFalse();
        }
        // free again once the first is closed
        try (TimelineRequests.Registration again = requests.register(id)) {
            assertThat(again.registered()).isTrue();
        }
    }

    @Test
    void closeRemovesOnlyItsOwnRegistration() {
        UUID id = UUID.randomUUID();
        TimelineRequests.Registration first = requests.register(id);
        first.close();
        TimelineRequests.Registration second = requests.register(id);
        first.close();   // a stale close must not drop the newer registration
        assertThat(requests.size()).isEqualTo(1);
        requests.cancel(id);
        assertThat(second.token().isCancelled()).isTrue();
        assertThat(first.token().isCancelled()).isFalse();
        second.close();
        assertThat(requests.size()).isZero();
    }

    @Test
    void cancellingAnUnknownIdIsANoOp() {
        try (TimelineRequests.Registration reg = requests.register(UUID.randomUUID())) {
            requests.cancel(UUID.randomUUID());
            assertThat(reg.token().isCancelled()).isFalse();
            assertThat(requests.size()).isEqualTo(1);
        }
    }

    @Test
    void pastTheCapARequestRunsUnregistered() {
        List<TimelineRequests.Registration> live = new java.util.ArrayList<>();
        for (int i = 0; i < TimelineRequests.MAX_LIVE; i++) live.add(requests.register(UUID.randomUUID()));
        assertThat(requests.size()).isEqualTo(1024);

        UUID extra = UUID.randomUUID();
        TimelineRequests.Registration over = requests.register(extra);
        assertThat(over.registered()).isFalse();
        assertThat(requests.size()).isEqualTo(1024);
        requests.cancel(extra);
        assertThat(over.token().isCancelled()).isFalse();
        over.close();
        assertThat(requests.size()).isEqualTo(1024);

        live.forEach(TimelineRequests.Registration::close);
        assertThat(requests.size()).isZero();
    }

    @Test
    void withoutAnIdNothingIsBound() {
        assertThat(requests.run(null, TimelineRequests::current)).isNull();
        assertThat(requests.size()).isZero();
    }

    @Test
    void theRegisteredTokenIsBoundForTheCall() {
        UUID id = UUID.randomUUID();
        CancelToken bound = requests.run(id, () -> {
            requests.cancel(id);
            return TimelineRequests.current();
        });
        assertThat(bound).isNotNull();
        assertThat(bound.isCancelled()).isTrue();
        assertThat(TimelineRequests.current()).isNull();
    }

    enum Outcome { SUCCESS, ERROR, CANCEL, TIMEOUT }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void registryIsEmptyAfterEveryOutcome(Outcome outcome) throws Exception {
        Duration timeout = outcome == Outcome.TIMEOUT ? Duration.ofMillis(300) : Duration.ofSeconds(30);
        try (var executor = new StreamQueryExecutor(base, timeout, 2)) {
            UUID id = UUID.randomUUID();
            SqlQuery q = switch (outcome) {
                case SUCCESS -> new SqlQuery("SELECT 1", List.of());
                case ERROR -> new SqlQuery("SELECT * FROM no_such_table", List.of());
                case CANCEL, TIMEOUT -> StreamQueryExecutorTest.SLOW;
            };
            CompletableFuture<Throwable> call = CompletableFuture.supplyAsync(() -> {
                try {
                    requests.run(id, () -> executor.query(q, rs -> rs.next()));
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            if (outcome == Outcome.CANCEL) {
                await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);
                requests.cancel(id);
            }
            Throwable t = call.get(10, TimeUnit.SECONDS);
            switch (outcome) {
                case SUCCESS -> assertThat(t).isNull();
                case ERROR, TIMEOUT -> assertThat(t).isInstanceOf(UpstreamUnavailableException.class);
                case CANCEL -> assertThat(t).isInstanceOf(RequestCancelledException.class);
            }
            assertThat(requests.size()).isZero();
        }
    }

    @Test
    void aCancelledQueryOfAnotherOriginPassesThrough() {
        // a QueryCancelledException the request's own token did not cause is not turned into a cancelled request
        assertThatThrownBy(() -> requests.run(UUID.randomUUID(), () -> {
            throw new QueryCancelledException();
        })).isInstanceOf(QueryCancelledException.class);
        assertThat(requests.size()).isZero();
    }

    @Test
    void detachedRunsUnderAFreshToken() {
        UUID id = UUID.randomUUID();
        CancelToken inner = requests.run(id, () -> {
            requests.cancel(id);
            return TimelineRequests.detached(TimelineRequests::current);
        });
        assertThat(inner).isNotNull();
        assertThat(inner.isCancelled()).isFalse();
    }
}
