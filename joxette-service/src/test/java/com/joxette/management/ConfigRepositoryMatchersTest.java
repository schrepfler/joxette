package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Spec 4.2/4.4/4.6: matchers addressed by id, dense ordinals, validation, and the deprecated label paths. */
class ConfigRepositoryMatchersTest {

    Connection conn;
    ConfigRepository repo;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.upsertEntityType("fixture", 16);
        repo.upsertSource("fixture", "feed", "both", List.of(
                new MatcherConfig("marketSet", IdSource.VALUE, "$.marketSet.fixtureId"),
                new MatcherConfig(null, IdSource.VALUE, "$.fixture.id")));
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    @Test
    void listSources_returnsMatchersInOrdinalOrderWithIdsAndOrdinals() throws Exception {
        List<MatcherConfig> matchers = repo.listSources("fixture").getFirst().matchers();

        assertThat(matchers).extracting(MatcherConfig::ordinal).containsExactly(0, 1);
        assertThat(matchers).extracting(MatcherConfig::id).doesNotContainNull().doesNotHaveDuplicates();
        assertThat(matchers.get(1).messageType()).isNull();
    }

    @Test
    void upsertSource_returnsTheStoredMatchers_andKeepsRepeatedLabelsAsSeparateMatchers() throws Exception {
        EntitySourceConfig src = repo.upsertSource("fixture", "feed", "both", List.of(
                new MatcherConfig("resultSet", IdSource.VALUE, "$.resultSet.fixtureId"),
                new MatcherConfig("resultSet", IdSource.VALUE, "$.resultSet.id")));

        assertThat(src.matchers()).extracting(MatcherConfig::ordinal).containsExactly(0, 1);
        assertThat(src.matchers()).extracting(MatcherConfig::id).doesNotContainNull();
        assertThat(rows()).containsExactly(
                "0|resultSet|value|$.resultSet.fixtureId",
                "1|resultSet|value|$.resultSet.id");
    }

    @Test
    void upsertSource_withAnInvalidList_changesNothing() throws Exception {
        List<String> before = rows();

        assertThatThrownBy(() -> repo.upsertSource("fixture", "feed", "entity_only", List.of(
                new MatcherConfig("a", IdSource.KEY, null), new MatcherConfig("b", IdSource.KEY, null))))
                .isInstanceOf(ValidationException.class).hasMessageContaining("duplicate");

        assertThat(rows()).isEqualTo(before);
        assertThat(repo.listSources("fixture").getFirst().mode()).isEqualTo(TopicMode.BOTH);
    }

    @Test
    void replaceMatchers_reordersAndKeepsIds() throws Exception {
        List<MatcherConfig> before = repo.listMatchers("fixture", "feed");
        List<MatcherConfig> reversed = new ArrayList<>(before);
        Collections.reverse(reversed);

        List<MatcherConfig> after = repo.replaceMatchers("fixture", "feed", reversed);

        assertThat(after).extracting(MatcherConfig::id).containsExactly(before.get(1).id(), before.get(0).id());
        assertThat(after).extracting(MatcherConfig::ordinal).containsExactly(0, 1);
    }

    @Test
    void replaceMatchers_keepsListedIds_assignsNewOnes_andDropsTheRest() throws Exception {
        List<MatcherConfig> before = repo.listMatchers("fixture", "feed");

        List<MatcherConfig> after = repo.replaceMatchers("fixture", "feed", List.of(
                new MatcherConfig("coverage", IdSource.HEADER, "fixture-id"),
                before.get(1)));

        assertThat(after).extracting(MatcherConfig::ordinal).containsExactly(0, 1);
        assertThat(after.get(1).id()).isEqualTo(before.get(1).id());
        assertThat(after.get(0).id()).isNotIn(before.get(0).id(), before.get(1).id());
        assertThat(after).extracting(MatcherConfig::messageType).containsExactly("coverage", null);
    }

    @Test
    void insertMatcher_atAPosition_renumbersDensely_andAllowsADuplicateLabel() throws Exception {
        MatcherConfig created = repo.insertMatcher("fixture", "feed",
                new MatcherConfig("marketSet", IdSource.HEADER, "fixture-id"), 1);

        assertThat(created.ordinal()).isEqualTo(1);
        assertThat(repo.listMatchers("fixture", "feed")).extracting(MatcherConfig::ordinal).containsExactly(0, 1, 2);
        assertThat(repo.listMatchers("fixture", "feed")).filteredOn(m -> "marketSet".equals(m.messageType())).hasSize(2);
    }

    @ParameterizedTest(name = "position {0}")
    @CsvSource({"-1", "3"})
    void insertMatcher_outsideTheList_isRejected(int position) {
        assertThatThrownBy(() -> repo.insertMatcher("fixture", "feed",
                new MatcherConfig(null, IdSource.KEY, null), position))
                .isInstanceOf(ValidationException.class).hasMessageContaining("position");
    }

    /**
     * Every rewrite moves ordinals the UNIQUE (entity_type, topic, ordinal) index already holds; DuckDB checks it
     * eagerly, so this drives front inserts, middle deletes and reversals over a longer list.
     */
    @Test
    void renumbering_staysDenseAndKeepsIds_acrossInsertsDeletesAndReorders() throws Exception {
        for (int i = 0; i < 5; i++) {
            repo.insertMatcher("fixture", "feed", new MatcherConfig("m" + i, IdSource.VALUE, "$.m" + i), 0);
        }
        List<MatcherConfig> seven = repo.listMatchers("fixture", "feed");
        assertThat(seven).extracting(MatcherConfig::messageType)
                .containsExactly("m4", "m3", "m2", "m1", "m0", "marketSet", null);

        assertThat(repo.deleteMatcherById("fixture", "feed", seven.get(3).id())).isTrue();
        assertThat(repo.deleteMatcherById("fixture", "feed", seven.get(0).id())).isTrue();
        List<MatcherConfig> five = repo.listMatchers("fixture", "feed");
        assertThat(five).extracting(MatcherConfig::ordinal).containsExactly(0, 1, 2, 3, 4);
        assertThat(five).extracting(MatcherConfig::id).containsExactly(
                seven.get(1).id(), seven.get(2).id(), seven.get(4).id(), seven.get(5).id(), seven.get(6).id());

        List<MatcherConfig> reversed = new ArrayList<>(five);
        Collections.reverse(reversed);
        repo.replaceMatchers("fixture", "feed", reversed);
        repo.replaceMatchers("fixture", "feed", five);

        assertThat(repo.listMatchers("fixture", "feed")).isEqualTo(five);
        assertThat(rows()).hasSize(5);
    }

    @Test
    void updateMatcher_changesInPlace_andDeleteRenumbers() throws Exception {
        MatcherConfig first = repo.listMatchers("fixture", "feed").getFirst();

        MatcherConfig updated = repo.updateMatcher("fixture", "feed", first.id(), "", IdSource.KEY, null);
        assertThat(updated.id()).isEqualTo(first.id());
        assertThat(updated.ordinal()).isZero();
        assertThat(updated.messageType()).isNull();
        assertThat(updated.idSource()).isEqualTo(IdSource.KEY);

        assertThat(repo.deleteMatcherById("fixture", "feed", first.id())).isTrue();
        assertThat(repo.deleteMatcherById("fixture", "feed", first.id())).isFalse();
        assertThat(repo.listMatchers("fixture", "feed")).extracting(MatcherConfig::ordinal).containsExactly(0);
    }

    @Test
    void nullLabelledMatcher_isPatchedAndDeletedById() throws Exception {
        MatcherConfig unlabelled = repo.listMatchers("fixture", "feed").get(1);

        MatcherConfig patched = repo.updateMatcher("fixture", "feed", unlabelled.id(), null, null, "$.fixture.ref");
        assertThat(patched).isEqualTo(new MatcherConfig(unlabelled.id(), 1, null, IdSource.VALUE, "$.fixture.ref"));

        MatcherConfig labelled = repo.updateMatcher("fixture", "feed", unlabelled.id(), "fixture", null, null);
        assertThat(labelled.messageType()).isEqualTo("fixture");

        assertThat(repo.deleteMatcherById("fixture", "feed", unlabelled.id())).isTrue();
        assertThat(repo.listMatchers("fixture", "feed")).extracting(MatcherConfig::messageType).containsExactly("marketSet");
    }

    @Test
    void updateMatcher_unknownOrForeignId_isNotFound() throws Exception {
        repo.upsertSource("fixture", "other", "entity_only", List.of(new MatcherConfig("x", IdSource.KEY, null)));
        int foreign = repo.listMatchers("fixture", "other").getFirst().id();

        assertThatThrownBy(() -> repo.updateMatcher("fixture", "feed", foreign, "y", null, null))
                .isInstanceOf(ResourceNotFoundException.class);
        assertThat(repo.deleteMatcherById("fixture", "feed", foreign)).isFalse();
        assertThat(repo.listMatchers("fixture", "other")).hasSize(1);
    }

    @Test
    void updateMatcher_intoAnExactDuplicate_isRejected() throws Exception {
        MatcherConfig unlabelled = repo.listMatchers("fixture", "feed").get(1);

        assertThatThrownBy(() -> repo.updateMatcher("fixture", "feed", unlabelled.id(), null, null, "$.marketSet.fixtureId"))
                .isInstanceOf(ValidationException.class).hasMessageContaining("duplicate");
    }

    static Stream<Arguments> invalidLists() {
        MatcherConfig a = new MatcherConfig("a", IdSource.VALUE, "$.a");
        return Stream.of(
                Arguments.of("33 matchers", IntStream.range(0, 33)
                        .mapToObj(i -> new MatcherConfig(null, IdSource.VALUE, "$.f" + i)).toList(), "at most 32"),
                Arguments.of("exact duplicate", List.of(a, new MatcherConfig("b", IdSource.VALUE, "$.a")), "duplicate"),
                Arguments.of("blank value expression", List.of(new MatcherConfig(null, IdSource.VALUE, " ")), "expression"),
                Arguments.of("missing header name", List.of(new MatcherConfig(null, IdSource.HEADER, null)), "expression"),
                Arguments.of("missing source", List.of(new MatcherConfig(null, null, "$.a")), "idSource"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidLists")
    void replaceMatchers_rejectsInvalidLists(String name, List<MatcherConfig> list, String message) throws Exception {
        List<String> before = rows();

        assertThatThrownBy(() -> repo.replaceMatchers("fixture", "feed", list))
                .isInstanceOf(ValidationException.class).hasMessageContaining(message);
        assertThat(rows()).isEqualTo(before);
    }

    @Test
    void insertMatcher_beyond32_isRejected() throws Exception {
        repo.replaceMatchers("fixture", "feed", IntStream.range(0, 32)
                .mapToObj(i -> new MatcherConfig(null, IdSource.VALUE, "$.f" + i)).toList());

        assertThatThrownBy(() -> repo.insertMatcher("fixture", "feed", new MatcherConfig(null, IdSource.KEY, null), null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("at most 32");
        assertThat(rows()).hasSize(32);
    }

    @Test
    void replaceMatchers_rejectsAnIdFromAnotherPair() throws Exception {
        repo.upsertSource("fixture", "other", "entity_only", List.of(new MatcherConfig("x", IdSource.KEY, null)));
        Integer foreign = repo.listMatchers("fixture", "other").getFirst().id();

        assertThatThrownBy(() -> repo.replaceMatchers("fixture", "feed",
                List.of(new MatcherConfig(foreign, null, "x", IdSource.KEY, null))))
                .isInstanceOf(ValidationException.class).hasMessageContaining("does not belong");
    }

    @Test
    void replaceMatchers_rejectsTheSameIdTwice() throws Exception {
        MatcherConfig first = repo.listMatchers("fixture", "feed").getFirst();

        assertThatThrownBy(() -> repo.replaceMatchers("fixture", "feed", List.of(
                first, new MatcherConfig(first.id(), null, "x", IdSource.KEY, null))))
                .isInstanceOf(ValidationException.class).hasMessageContaining("more than once");
    }

    // -------------------------------------------------------------------------
    // Deprecated label paths (spec 4.6), kept until the API moves to ids (Task A4)
    // -------------------------------------------------------------------------

    @Test
    @SuppressWarnings("deprecation")
    void addEntityMatcher_withOneMatchingLabel_updatesItInPlace() throws Exception {
        MatcherConfig before = repo.listMatchers("fixture", "feed").getFirst();

        MatcherConfig stored = repo.addEntityMatcher("fixture", "feed", new MatcherConfig("marketSet", IdSource.KEY, null));

        assertThat(stored).isEqualTo(new MatcherConfig(before.id(), 0, "marketSet", IdSource.KEY, null));
        assertThat(rows()).containsExactly("0|marketSet|key|null", "1|null|value|$.fixture.id");
    }

    @Test
    @SuppressWarnings("deprecation")
    void addEntityMatcher_withANewLabel_appends() throws Exception {
        MatcherConfig stored = repo.addEntityMatcher("fixture", "feed",
                new MatcherConfig("coverage", IdSource.HEADER, "fixture-id"));

        assertThat(stored.ordinal()).isEqualTo(2);
        assertThat(stored.id()).isNotNull();
        assertThat(rows()).last().isEqualTo("2|coverage|header|fixture-id");
    }

    @Test
    @SuppressWarnings("deprecation")
    void labelPaths_withSeveralMatchingLabels_areConflicts() throws Exception {
        repo.insertMatcher("fixture", "feed", new MatcherConfig("marketSet", IdSource.KEY, null), null);
        List<String> before = rows();

        assertThatThrownBy(() -> repo.addEntityMatcher("fixture", "feed",
                new MatcherConfig("marketSet", IdSource.HEADER, "h")))
                .isInstanceOf(ConflictException.class);
        assertThatThrownBy(() -> repo.deleteEntityMatcher("fixture", "feed", "marketSet"))
                .isInstanceOf(ConflictException.class);
        assertThat(rows()).isEqualTo(before);
    }

    @Test
    @SuppressWarnings("deprecation")
    void deleteEntityMatcher_byLabel_renumbers_andNeverMatchesANullLabel() throws Exception {
        assertThat(repo.deleteEntityMatcher("fixture", "feed", "null")).isFalse();
        assertThat(repo.deleteEntityMatcher("fixture", "feed", "marketSet")).isTrue();
        assertThat(repo.deleteEntityMatcher("fixture", "feed", "marketSet")).isFalse();

        assertThat(rows()).containsExactly("0|null|value|$.fixture.id");
    }

    // -------------------------------------------------------------------------
    // Rows stored before A3's validation, atomic rewrites, created_at
    // -------------------------------------------------------------------------

    @Test
    @SuppressWarnings("deprecation")
    void legacyRows_withDuplicatesOrNoExpression_doNotBlockEditsToTheRest() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("""
                    INSERT INTO entity_source_matchers (entity_type, topic, ordinal, message_type, id_source, id_expression)
                    VALUES ('fixture', 'legacy', 0, 'a', 'value', '$.id'),
                           ('fixture', 'legacy', 1, 'b', 'value', '$.id'),
                           ('fixture', 'legacy', 2, 'c', 'header', NULL)""");
        }

        repo.addEntityMatcher("fixture", "legacy", new MatcherConfig("coverage", IdSource.KEY, null));
        MatcherConfig inserted = repo.insertMatcher("fixture", "legacy",
                new MatcherConfig(null, IdSource.VALUE, "$.fixture.id"), 0);
        int second = repo.listMatchers("fixture", "legacy").get(2).id();
        repo.updateMatcher("fixture", "legacy", second, null, null, "$.other.id");
        repo.addEntityMatcher("fixture", "legacy", new MatcherConfig("a", IdSource.VALUE, "$.id.v2"));

        assertThat(repo.listMatchers("fixture", "legacy"))
                .extracting(m -> m.ordinal() + "|" + m.messageType() + "|" + m.idSource() + "|" + m.idExpression())
                .containsExactly("0|null|value|$.fixture.id", "1|a|value|$.id.v2", "2|b|value|$.other.id",
                        "3|c|header|null", "4|coverage|key|null");
        assertThat(inserted.ordinal()).isZero();
        // The changed entry itself is still checked against the others.
        assertThatThrownBy(() -> repo.insertMatcher("fixture", "legacy",
                new MatcherConfig("d", IdSource.VALUE, "$.other.id"), null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("duplicate");
    }

    static Stream<Arguments> failingWrites() {
        return Stream.of(
                Arguments.of("replaceMatchers", 1, (Write) r -> r.replaceMatchers("fixture", "feed", List.of(
                        new MatcherConfig("x", IdSource.KEY, null), new MatcherConfig("y", IdSource.VALUE, "$.y")))),
                Arguments.of("insertMatcher", 1, (Write) r -> r.insertMatcher("fixture", "feed",
                        new MatcherConfig("x", IdSource.KEY, null), 0)),
                Arguments.of("deleteMatcherById", 0, (Write) r -> r.deleteMatcherById("fixture", "feed",
                        r.listMatchers("fixture", "feed").getFirst().id())),
                Arguments.of("upsertSource", 1, (Write) r -> r.upsertSource("fixture", "feed", "entity_only", List.of(
                        new MatcherConfig("x", IdSource.KEY, null), new MatcherConfig("y", IdSource.VALUE, "$.y")))));
    }

    @ParameterizedTest(name = "{0}: matcher INSERT #{1} (0-based) fails")
    @MethodSource("failingWrites")
    void aFailureMidRewrite_leavesThePreviousListAndHeaderIntact(String name, int okInserts, Write write)
            throws Exception {
        AtomicInteger insertsBeforeFailure = new AtomicInteger(okInserts);
        ConfigRepository failing = new ConfigRepository(failSecondMatcherInsert(conn, insertsBeforeFailure),
                new JoxetteProperties());
        List<MatcherConfig> before = repo.listMatchers("fixture", "feed");

        assertThatThrownBy(() -> write.apply(failing)).isInstanceOf(SQLException.class).hasMessageContaining("injected");

        assertThat(repo.listMatchers("fixture", "feed")).isEqualTo(before);
        assertThat(repo.listSources("fixture").getFirst().mode()).isEqualTo(TopicMode.BOTH);
        assertThat(conn.getAutoCommit()).isTrue();
        repo.insertMatcher("fixture", "feed", new MatcherConfig("after", IdSource.KEY, null), null);   // usable
    }

    @Test
    void rewrite_keepsCreatedAtForKeptIds() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("UPDATE entity_source_matchers SET created_at = TIMESTAMPTZ '2020-01-02 03:04:05+00'");
        }
        List<MatcherConfig> before = repo.listMatchers("fixture", "feed");
        List<MatcherConfig> reversed = new ArrayList<>(before);
        Collections.reverse(reversed);
        reversed.add(new MatcherConfig("new", IdSource.KEY, null));

        repo.replaceMatchers("fixture", "feed", reversed);

        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                     SELECT count(*) FILTER (WHERE created_at = TIMESTAMPTZ '2020-01-02 03:04:05+00'),
                            count(*) FILTER (WHERE created_at > TIMESTAMPTZ '2021-01-01 00:00:00+00')
                     FROM entity_source_matchers WHERE entity_type = 'fixture' AND topic = 'feed'""")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(2);
            assertThat(rs.getInt(2)).isEqualTo(1);
        }
    }

    @FunctionalInterface
    interface Write {
        Object apply(ConfigRepository repo) throws Exception;
    }

    /** {@code conn}, except that INSERTs into entity_source_matchers fail after {@code okInserts} succeeded. */
    private static Connection failSecondMatcherInsert(Connection conn, AtomicInteger okInserts) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    Object result = invoke(conn, method, args);
                    if (!method.getName().equals("prepareStatement")
                            || !((String) args[0]).contains("INSERT INTO entity_source_matchers")) {
                        return result;
                    }
                    PreparedStatement ps = (PreparedStatement) result;
                    return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                            new Class<?>[]{PreparedStatement.class}, (p2, m2, a2) -> {
                                if (m2.getName().equals("executeUpdate") && okInserts.getAndDecrement() <= 0) {
                                    throw new SQLException("injected failure");
                                }
                                return invoke(ps, m2, a2);
                            });
                });
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private List<String> rows() throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                     SELECT ordinal, message_type, id_source, id_expression FROM entity_source_matchers
                     WHERE entity_type = 'fixture' AND topic = 'feed' ORDER BY ordinal""")) {
            while (rs.next()) {
                out.add(rs.getInt(1) + "|" + rs.getString(2) + "|" + rs.getString(3) + "|" + rs.getString(4));
            }
        }
        return out;
    }
}
