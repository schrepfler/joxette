package com.joxette.db;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Spec 4.3: a pre-migration database keeps its routing order and ids, and loses the message_type uniqueness. */
class EntitySourceMatchersMigrationTest {

    Connection conn;

    @BeforeEach
    void setUp() throws SQLException {
        conn = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE SEQUENCE seq_entity_source_matchers START 1");
            st.execute("""
                    CREATE TABLE entity_source_matchers (
                        id INTEGER PRIMARY KEY DEFAULT nextval('seq_entity_source_matchers'),
                        entity_type VARCHAR NOT NULL, topic VARCHAR NOT NULL, message_type VARCHAR NOT NULL,
                        id_source VARCHAR NOT NULL DEFAULT 'value' CHECK (id_source IN ('key', 'value', 'header')),
                        id_expression VARCHAR, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        UNIQUE (entity_type, topic, message_type))""");
            st.execute("""
                    INSERT INTO entity_source_matchers (entity_type, topic, message_type, id_source, id_expression) VALUES
                      ('fixture', 'feed', 'marketSet', 'value', '$.marketSet.fixtureId'),
                      ('fixture', 'feed', 'resultSet', 'value', '$.resultSet.fixtureId'),
                      ('market',  'feed', 'marketSet', 'value', '$.marketSet.id'),
                      ('fixture', 'feed', 'coverage',  'header', 'fixture-id')""");
        }
    }

    @AfterEach
    void tearDown() throws SQLException {
        conn.close();
    }

    @ParameterizedTest(name = "{0}/{1} ordinal {2} keeps id {3}")
    @CsvSource({
            "fixture, marketSet, 0, 1",
            "fixture, resultSet, 1, 2",
            "fixture, coverage,  2, 4",
            "market,  marketSet, 0, 3"})
    void migration_keepsIdsAndTodaysOrder(String type, String label, int ordinal, int id) throws SQLException {
        SchemaManager.migrateEntitySourceMatchers(conn);

        try (var ps = conn.prepareStatement(
                "SELECT id, message_type FROM entity_source_matchers WHERE entity_type = ? AND topic = 'feed' AND ordinal = ?")) {
            ps.setString(1, type);
            ps.setInt(2, ordinal);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("id")).isEqualTo(id);
                assertThat(rs.getString("message_type")).isEqualTo(label);
            }
        }
    }

    @Test
    void migration_dropsLabelUniqueness_allowsNullLabels_andIsIdempotent() throws SQLException {
        SchemaManager.migrateEntitySourceMatchers(conn);
        SchemaManager.migrateEntitySourceMatchers(conn);   // second run: ordinal exists, nothing happens

        try (Statement st = conn.createStatement()) {
            st.execute("""
                    INSERT INTO entity_source_matchers (entity_type, topic, ordinal, message_type, id_source, id_expression)
                    VALUES ('fixture', 'feed', 3, 'marketSet', 'value', '$.fixture.id'),
                           ('fixture', 'feed', 4, NULL, 'key', NULL)""");
            try (ResultSet rs = st.executeQuery(
                    "SELECT id FROM entity_source_matchers WHERE entity_type = 'fixture' ORDER BY ordinal")) {
                List<Integer> ids = new ArrayList<>();
                while (rs.next()) ids.add(rs.getInt(1));
                assertThat(ids).startsWith(1, 2, 4).hasSize(5);
                assertThat(ids.get(3)).isGreaterThan(4);   // the sequence continues past the kept ids
            }
        }
        assertThat(SchemaManager.hasColumn(conn, "entity_source_matchers", "ordinal")).isTrue();
    }

    @Test
    void migration_normalisesTheLegacyPluralHeadersSource() throws SQLException {
        // The first schema's CHECK allowed 'headers' (plural); the rebuild copies such a row as 'header'.
        recreateLegacyTable("CHECK (id_source IN ('key', 'value', 'headers'))", "headers");

        SchemaManager.migrateEntitySourceMatchers(conn);

        assertThat(SchemaManager.hasColumn(conn, "entity_source_matchers", "ordinal")).isTrue();
        assertThat(matcherRows()).containsExactly("1|0|value|$.marketSet.fixtureId", "2|1|header|fixture-id");
    }

    @Test
    void migration_rollsBackAndKeepsEveryMatcher_whenARowCannotBeCopied() throws SQLException {
        // A source the new CHECK rejects and the migration does not map: the rebuild fails and rolls back.
        recreateLegacyTable("", "payload");

        assertThatThrownBy(() -> SchemaManager.migrateEntitySourceMatchers(conn)).isInstanceOf(SQLException.class);

        assertThat(conn.getAutoCommit()).isTrue();
        assertThat(SchemaManager.hasColumn(conn, "entity_source_matchers", "ordinal")).isFalse();
        assertThat(matcherRows()).containsExactly("1|null|value|$.marketSet.fixtureId", "2|null|payload|fixture-id");
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT count(*) FROM information_schema.tables WHERE table_name = 'entity_source_matchers_v2'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isZero();
        }
    }

    private void recreateLegacyTable(String idSourceCheck, String secondSource) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE entity_source_matchers");
            st.execute("DROP SEQUENCE seq_entity_source_matchers");
            st.execute("CREATE SEQUENCE seq_entity_source_matchers START 1");
            st.execute("""
                    CREATE TABLE entity_source_matchers (
                        id INTEGER PRIMARY KEY DEFAULT nextval('seq_entity_source_matchers'),
                        entity_type VARCHAR NOT NULL, topic VARCHAR NOT NULL, message_type VARCHAR NOT NULL,
                        id_source VARCHAR NOT NULL %s,
                        id_expression VARCHAR, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        UNIQUE (entity_type, topic, message_type))""".formatted(idSourceCheck));
        }
        try (var ps = conn.prepareStatement("""
                INSERT INTO entity_source_matchers (entity_type, topic, message_type, id_source, id_expression) VALUES
                  ('fixture', 'feed', 'marketSet', 'value', '$.marketSet.fixtureId'),
                  ('fixture', 'feed', 'coverage',  ?, 'fixture-id')""")) {
            ps.setString(1, secondSource);
            ps.executeUpdate();
        }
    }

    /** {@code id|ordinal|id_source|id_expression}; ordinal is {@code null} before the migration. */
    private List<String> matcherRows() throws SQLException {
        boolean migrated = SchemaManager.hasColumn(conn, "entity_source_matchers", "ordinal");
        List<String> out = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, " + (migrated ? "ordinal" : "NULL")
                     + ", id_source, id_expression FROM entity_source_matchers ORDER BY id")) {
            while (rs.next()) {
                out.add(rs.getInt(1) + "|" + rs.getString(2) + "|" + rs.getString(3) + "|" + rs.getString(4));
            }
        }
        return out;
    }
}
