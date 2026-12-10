package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.PreconditionFailedException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfigRepositoryTaggingRulesTest {

    Connection conn;
    ConfigRepository repo;

    static TopicMatcherConfig rule(String label, LabelFrom from, IdSource source, String expression) {
        return new TopicMatcherConfig("feed", null, null, label, from, source, expression);
    }

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.replaceTaggingRules("feed", List.of(
                rule("marketSet", LabelFrom.LITERAL, IdSource.VALUE, "$.marketSet"),
                rule(null, LabelFrom.VALUE, IdSource.HEADER, "__TypeId__")), null);
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    @Test
    void replaceKeepsIdsAndOrder_andReturnsTheVersion() throws Exception {
        List<TopicMatcherConfig> stored = repo.listTopicMatchers("feed");
        ConfigRepository.VersionedTagging v = repo.replaceTaggingRules("feed", List.of(stored.get(1),
                rule(null, LabelFrom.FIRST_KEY, IdSource.VALUE, null), stored.get(0)), null);
        assertThat(v.rules()).extracting(TopicMatcherConfig::id).containsExactly(stored.get(1).id(), v.rules().get(1).id(), stored.get(0).id());
        assertThat(v.rules()).extracting(TopicMatcherConfig::ordinal).containsExactly(0, 1, 2);
        assertThat(v.version()).isEqualTo(RuleListVersion.taggingRules(repo.listTopicMatchers("feed")));
    }

    @Test
    void aStaleIfMatchIsRefused() {
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", List.of(), "0000000000000000"))
                .isInstanceOf(PreconditionFailedException.class);
    }

    static Stream<Arguments> invalid() {
        return Stream.of(
                Arguments.of("firstKey on a header", List.of(rule(null, LabelFrom.FIRST_KEY, IdSource.HEADER, null)), "idSource"),
                Arguments.of("firstKey with an expression", List.of(rule(null, LabelFrom.FIRST_KEY, IdSource.VALUE, "$.a")), "idExpression"),
                Arguments.of("value with a literal label", List.of(rule("x", LabelFrom.VALUE, IdSource.VALUE, "$.a")), "messageType"),
                Arguments.of("literal without a label", List.of(rule("  ", LabelFrom.LITERAL, IdSource.VALUE, "$.a")), "messageType"),
                Arguments.of("value without an expression", List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, null)), "idExpression"),
                Arguments.of("duplicate whatever the labels", List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, "$.a"),
                        rule("y", LabelFrom.LITERAL, IdSource.VALUE, " $.a ")), "rules"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalid")
    void invalidRulesAre400s(String name, List<TopicMatcherConfig> rules, String field) {
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", rules, null))
                .isInstanceOfSatisfying(ValidationException.class, e -> assertThat(e.errors().getFirst().get("field")).isEqualTo(field));
    }

    @Test
    void theSameExpressionWithAnotherLabelSourceIsNoDuplicate() throws Exception {
        repo.replaceTaggingRules("feed", List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, "$.a"),
                rule(null, LabelFrom.VALUE, IdSource.VALUE, "$.a")), null);
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
    }

    @Test
    void atMost32Rules() {
        List<TopicMatcherConfig> many = new ArrayList<>();
        for (int i = 0; i < 33; i++) many.add(rule("t" + i, LabelFrom.LITERAL, IdSource.VALUE, "$.f" + i));
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", many, null)).isInstanceOf(ValidationException.class);
    }

    @Test
    void insertAtAPosition_updateInPlace_deleteById() throws Exception {
        TopicMatcherConfig inserted = repo.insertTaggingRule("feed", rule("fixture", LabelFrom.LITERAL, IdSource.KEY, null), 0);
        assertThat(inserted.ordinal()).isZero();
        TopicMatcherConfig updated = repo.updateTaggingRule("feed", inserted.id(), "fixtureV2", null, null, null);
        assertThat(updated.id()).isEqualTo(inserted.id());
        assertThat(updated.messageType()).isEqualTo("fixtureV2");
        assertThat(repo.deleteTaggingRuleById("feed", inserted.id())).isTrue();
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
    }

    @Test
    @SuppressWarnings("deprecation")
    void theDeprecatedLabelUpsertUpdatesInPlaceOrAppends() throws Exception {
        int id = repo.listTopicMatchers("feed").getFirst().id();
        TopicMatcherConfig updated = repo.upsertTopicMatcher("feed", "marketSet", "value", "$.ms");
        assertThat(updated.id()).isEqualTo(id);
        assertThat(updated.idExpression()).isEqualTo("$.ms");
        TopicMatcherConfig appended = repo.upsertTopicMatcher("feed", "resultSet", "value", "$.rs");
        assertThat(appended.ordinal()).isEqualTo(2);
        assertThat(repo.deleteTopicMatcher("feed", "resultSet")).isTrue();
        assertThat(repo.deleteTopicMatcher("feed", "nope")).isFalse();
    }

    @Test
    @SuppressWarnings("deprecation")
    void aLabelSeveralLiteralRulesShareIsAmbiguous() throws Exception {
        repo.replaceTaggingRules("feed", List.of(rule("same", LabelFrom.LITERAL, IdSource.VALUE, "$.a"),
                rule("same", LabelFrom.LITERAL, IdSource.VALUE, "$.b")), null);
        assertThatThrownBy(() -> repo.upsertTopicMatcher("feed", "same", "value", "$.c")).isInstanceOf(ConflictException.class);
    }

    @Test
    void storedDuplicatesMakeAPutOfTheStoredList400NamingBoth() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, id_expression) "
                    + "VALUES ('feed', 2, 'again', 'literal', 'value', '$.marketSet')");
        }
        List<TopicMatcherConfig> stored = repo.listTopicMatchers("feed");
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", stored, null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("[0]").hasMessageContaining("[2]");
    }

    @Test
    void aQuotedCurrentVersionIsAccepted_andTheReturnedVersionIsTheStoredOnes() throws Exception {
        String v0 = repo.versionedTaggingRules("feed").version();
        ConfigRepository.VersionedTagging after = repo.replaceTaggingRules("feed",
                List.of(rule("only", LabelFrom.LITERAL, IdSource.VALUE, "$.o")), "\"" + v0 + "\"");
        assertThat(after.version()).isNotEqualTo(v0).isEqualTo(repo.versionedTaggingRules("feed").version());
    }

    @Test
    void aStaleIfMatchNamesTheCurrentVersion_andChangesNothing() throws Exception {
        String current = repo.versionedTaggingRules("feed").version();
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", List.of(), "\"0000000000000000\""))
                .isInstanceOfSatisfying(PreconditionFailedException.class, e -> assertThat(e.currentVersion()).isEqualTo(current));
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
    }

    @Test
    void anIdOfAnotherTopicIsRefused() throws Exception {
        repo.replaceTaggingRules("other", List.of(new TopicMatcherConfig("other", null, null, "o", LabelFrom.LITERAL,
                IdSource.VALUE, "$.o")), null);
        int foreign = repo.listTopicMatchers("other").getFirst().id();
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed",
                List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, "$.x").withId(foreign)), null))
                .isInstanceOf(ValidationException.class);
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
    }

    @Test
    void twoConditionalReplacesOfTheSameVersion_exactlyOneSucceeds() throws Exception {
        try (Connection b = ((DuckDBConnection) conn).duplicate()) {
            ConfigRepository repoB = new ConfigRepository(b, new JoxetteProperties());
            String v0 = repo.versionedTaggingRules("feed").version();
            AtomicReference<Throwable> loser = new AtomicReference<>();
            ConfigTransactions.run(b, () -> {
                repoB.replaceTaggingRules("feed", List.of(rule("fromB", LabelFrom.LITERAL, IdSource.VALUE, "$.b")), v0);
                try {
                    repo.replaceTaggingRules("feed", List.of(rule("fromA", LabelFrom.LITERAL, IdSource.VALUE, "$.c")), v0);
                } catch (Throwable t) {
                    loser.set(t);
                }
            });
            assertThat(loser.get()).isInstanceOfSatisfying(PreconditionFailedException.class, e -> {
                assertThat(e.reason()).isEqualTo("concurrent-write");
                assertThat(e.currentVersion()).isNull();
            });
            assertThat(repo.listTopicMatchers("feed")).extracting(TopicMatcherConfig::messageType).containsExactly("fromB");
        }
    }

    @Test
    void labelFromWire() {
        assertThat(LabelFrom.fromWire(null)).isEqualTo(LabelFrom.LITERAL);
        assertThat(LabelFrom.fromWire("firstKey")).isEqualTo(LabelFrom.FIRST_KEY);
        assertThat(LabelFrom.VALUE.wire()).isEqualTo("value");
        assertThatThrownBy(() -> LabelFrom.fromWire("FIRST_KEY")).isInstanceOf(ValidationException.class);
    }
}
