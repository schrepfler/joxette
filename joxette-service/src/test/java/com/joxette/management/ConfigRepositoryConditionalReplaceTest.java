package com.joxette.management;

import com.joxette.api.error.PreconditionFailedException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Two connections to one database stand for two writers of the config database ("simulated nodes", spec 16). */
class ConfigRepositoryConditionalReplaceTest {

    final JoxetteProperties props = new JoxetteProperties();
    Connection a;
    Connection b;
    ConfigRepository repoA;
    ConfigRepository repoB;

    @BeforeEach
    void setUp() throws Exception {
        a = DuckDBTestSupport.newConnection();
        b = ((DuckDBConnection) a).duplicate();
        repoA = new ConfigRepository(a, props);
        repoB = new ConfigRepository(b, props);
        repoA.upsertEntityType("fixture", 16);
        repoA.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig("m1", IdSource.VALUE, "$.a")));
    }

    @AfterEach
    void tearDown() throws Exception {
        b.close();
        a.close();
    }

    @Test
    void twoConditionalReplacesOfTheSameVersion_exactlyOneSucceeds() throws Exception {
        String v0 = repoA.versionedMatchers("fixture", "feed").version();
        AtomicReference<Throwable> loser = new AtomicReference<>();
        ConfigTransactions.run(b, () -> {
            repoB.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), v0);
            try {   // B has not committed yet: A read v0 too, and its delete collides with B's
                repoA.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), v0);
            } catch (Throwable t) {
                loser.set(t);
            }
        });
        assertThat(loser.get()).isInstanceOfSatisfying(PreconditionFailedException.class, e -> {
            assertThat(e.reason()).isEqualTo("concurrent-write");
            assertThat(e.currentVersion()).isNull();
        });
        assertThat(repoA.listMatchers("fixture", "feed")).extracting(MatcherConfig::messageType).containsExactly("fromB");
    }

    /**
     * Both insert ordinal 0 of the pair: there are no rows to conflict on, and DuckDB checks UNIQUE across connections
     * only at COMMIT, so the first to commit wins. A's connection is wrapped so that B's whole conditional replace runs
     * (and commits) just before A's COMMIT; A then loses inside its own {@code replaceMatchers}.
     */
    @Test
    void twoConditionalWritersStartingFromAnEmptyList_exactlyOneSucceeds() throws Exception {
        repoA.upsertSource("fixture", "empty", "both", List.of());
        String v0 = repoA.versionedMatchers("fixture", "empty").version();
        AtomicReference<SqlRunnable> beforeCommit = new AtomicReference<>();
        Connection hooked = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("commit")) {
                        SqlRunnable hook = beforeCommit.getAndSet(null);
                        if (hook != null) hook.run();
                    }
                    try {
                        return method.invoke(a, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        ConfigRepository repoHooked = new ConfigRepository(hooked, props);
        beforeCommit.set(() ->
                repoB.replaceMatchers("fixture", "empty", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), v0));

        assertThatThrownBy(() -> repoHooked.replaceMatchers("fixture", "empty",
                List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), v0))
                .isInstanceOfSatisfying(PreconditionFailedException.class, e -> {
                    assertThat(e.reason()).isEqualTo("concurrent-write");
                    assertThat(e.currentVersion()).isNull();
                });
        assertThat(beforeCommit.get()).as("B's write ran").isNull();
        assertThat(repoA.listMatchers("fixture", "empty")).extracting(MatcherConfig::messageType).containsExactly("fromB");
        // the losing connection is still transactional: a later unconditional replace works and is atomic
        repoA.replaceMatchers("fixture", "empty", List.of(new MatcherConfig("again", IdSource.VALUE, "$.d")), null);
        assertThat(repoB.listMatchers("fixture", "empty")).extracting(MatcherConfig::messageType).containsExactly("again");
    }

    @FunctionalInterface
    interface SqlRunnable {
        void run() throws Exception;
    }

    @Test
    void aStaleVersionIsRefusedAndNamesTheCurrentOne() throws Exception {
        String v0 = repoA.versionedMatchers("fixture", "feed").version();
        ConfigRepository.VersionedMatchers after =
                repoB.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), v0);
        assertThatThrownBy(() -> repoA.replaceMatchers("fixture", "feed",
                List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), v0))
                .isInstanceOfSatisfying(PreconditionFailedException.class,
                        e -> assertThat(e.currentVersion()).isEqualTo(after.version()));
    }

    @Test
    void withoutIfMatchTheReplaceIsUnconditional() throws Exception {
        repoB.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), null);
        repoA.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), null);
        assertThat(repoA.listMatchers("fixture", "feed")).extracting(MatcherConfig::messageType).containsExactly("fromA");
    }
}
