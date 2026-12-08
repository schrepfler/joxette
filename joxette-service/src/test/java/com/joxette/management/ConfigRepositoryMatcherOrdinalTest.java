package com.joxette.management;

import com.joxette.config.JoxetteProperties;
import com.joxette.config.JoxetteProperties.Bootstrap.EntityEntry;
import com.joxette.config.JoxetteProperties.Bootstrap.EntityEntry.SourceMapping;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The existing matcher writes keep working on the ordinal table (Task A2): every insert gets the next ordinal, a write
 * with an existing label still updates that matcher in place, and list order is evaluation order.
 */
class ConfigRepositoryMatcherOrdinalTest {

    Connection conn;
    ConfigRepository repo;

    @BeforeEach
    void setUp() throws SQLException {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
    }

    @AfterEach
    void tearDown() throws SQLException {
        conn.close();
    }

    @Test
    void upsertSource_thenAddMatcher_assignsOrdinalsInListOrder_andUpdatesByLabel() throws SQLException {
        repo.upsertSource("fixture", "feed", "entity_only", List.of(
                new MatcherConfig("resultSet", IdSource.VALUE, "$.resultSet.fixtureId"),
                new MatcherConfig("marketSet", IdSource.VALUE, "$.marketSet.fixtureId"),
                new MatcherConfig("resultSet", IdSource.VALUE, "$.resultSet.id")));   // same label: merged, first slot
        repo.addEntityMatcher("fixture", "feed", new MatcherConfig("coverage", IdSource.HEADER, "fixture-id"));
        repo.addEntityMatcher("fixture", "feed", new MatcherConfig("marketSet", IdSource.KEY, null));   // update in place

        assertThat(rows()).containsExactly(
                "0|resultSet|value|$.resultSet.id",
                "1|marketSet|key|null",
                "2|coverage|header|fixture-id");
        assertThat(repo.listSources("fixture").getFirst().matchers())
                .extracting(MatcherConfig::messageType)
                .containsExactly("resultSet", "marketSet", "coverage");
    }

    @Test
    void bootstrapSeeding_usesListIndexOrdinals_andSkipsLabelsAlreadyPresent() throws SQLException {
        var props = new JoxetteProperties();
        var entity = new EntityEntry();
        entity.setType("fixture");
        var source = new SourceMapping();
        source.setTopic("feed");
        List<SourceMapping.Matcher> matchers = new ArrayList<>();
        for (String label : List.of("marketSet", "resultSet")) {
            var m = new SourceMapping.Matcher();
            m.setMessageType(label);
            m.setSource("value");
            m.setExpression("$." + label + ".fixtureId");
            matchers.add(m);
        }
        source.setMatchers(matchers);
        entity.setSources(List.of(source));
        props.getBootstrap().setEntities(List.of(entity));

        new ConfigRepository(conn, props).initialize();

        assertThat(rows()).containsExactly(
                "0|marketSet|value|$.marketSet.fixtureId",
                "1|resultSet|value|$.resultSet.fixtureId");

        // Seeding runs on every start: labels already present are left alone, a missing one is appended.
        repo.upsertSource("fixture", "feed", "entity_only",
                List.of(new MatcherConfig("resultSet", IdSource.KEY, null)));
        new ConfigRepository(conn, props).initialize();
        new ConfigRepository(conn, props).initialize();

        assertThat(rows()).containsExactly(
                "0|resultSet|key|null",
                "1|marketSet|value|$.marketSet.fixtureId");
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
