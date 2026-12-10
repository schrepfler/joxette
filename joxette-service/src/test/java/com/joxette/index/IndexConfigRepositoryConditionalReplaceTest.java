package com.joxette.index;

import com.joxette.api.error.PreconditionFailedException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Two connections to one database stand for two writers of the config database (spec 16). */
class IndexConfigRepositoryConditionalReplaceTest {

    final JoxetteProperties props = new JoxetteProperties();
    Connection a;
    Connection b;
    IndexConfigRepository repoA;
    IndexConfigRepository repoB;

    @BeforeEach
    void setUp() throws Exception {
        a = DuckDBTestSupport.newConnection();
        b = ((DuckDBConnection) a).duplicate();
        repoA = new IndexConfigRepository(a, props);
        repoB = new IndexConfigRepository(b, props);
        repoA.replaceFields("feed", List.of(field("status")));
    }

    @AfterEach
    void tearDown() throws Exception {
        b.close();
        a.close();
    }

    static IndexedFieldConfig field(String name) {
        return new IndexedFieldConfig(name, IdSource.VALUE, "$." + name, IndexedFieldType.STRING);
    }

    @Test
    void theReplaceReturnsTheReReadListAndItsVersion() throws Exception {
        String v0 = repoA.versionedFields("feed").version();
        IndexConfigRepository.VersionedFields after = repoA.replaceFields("feed", List.of(field("code")), "\"" + v0 + "\"");
        assertThat(after).isEqualTo(repoB.versionedFields("feed"));
        assertThat(after.fields()).extracting(IndexedFieldConfig::name).containsExactly("code");
    }

    @Test
    void twoConditionalReplacesOfTheSameVersion_exactlyOneSucceeds() throws Exception {
        String v0 = repoA.versionedFields("feed").version();
        AtomicReference<Throwable> loser = new AtomicReference<>();
        ConfigTransactions.run(b, () -> {
            repoB.replaceFields("feed", List.of(field("fromB")), v0);
            try {   // B has not committed yet: A reads v0 too, and its delete collides with B's
                repoA.replaceFields("feed", List.of(field("fromA")), v0);
            } catch (Throwable t) {
                loser.set(t);
            }
        });
        assertThat(loser.get()).isInstanceOfSatisfying(PreconditionFailedException.class, e -> {
            assertThat(e.reason()).isEqualTo("concurrent-write");
            assertThat(e.currentVersion()).isNull();
        });
        assertThat(repoA.listFields("feed")).extracting(IndexedFieldConfig::name).containsExactly("fromB");
    }

    @Test
    void aStaleVersionIsRefusedAndNamesTheCurrentOne() throws Exception {
        String v0 = repoA.versionedFields("feed").version();
        IndexConfigRepository.VersionedFields after = repoB.replaceFields("feed", List.of(field("fromB")), v0);
        assertThatThrownBy(() -> repoA.replaceFields("feed", List.of(field("fromA")), v0))
                .isInstanceOfSatisfying(PreconditionFailedException.class,
                        e -> assertThat(e.currentVersion()).isEqualTo(after.version()));
        assertThat(repoA.listFields("feed")).extracting(IndexedFieldConfig::name).containsExactly("fromB");
    }

    @Test
    void withoutIfMatchTheReplaceIsUnconditional() throws Exception {
        repoB.replaceFields("feed", List.of(field("fromB")), null);
        repoA.replaceFields("feed", List.of(field("fromA")), null);
        assertThat(repoA.listFields("feed")).extracting(IndexedFieldConfig::name).containsExactly("fromA");
    }
}
