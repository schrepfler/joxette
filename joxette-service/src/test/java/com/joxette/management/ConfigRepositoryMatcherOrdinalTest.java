package com.joxette.management;

import com.joxette.config.JoxetteProperties;
import com.joxette.config.JoxetteProperties.Bootstrap.EntityEntry;
import com.joxette.config.JoxetteProperties.Bootstrap.EntityEntry.SourceMapping;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Bootstrap seeding on the ordinal table: YAML list order is the ordinal, a label may be absent, and a pair is seeded
 * only while it has no matchers (seeding runs on every start; after that the REST API owns the list).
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
    void bootstrapSeeding_usesListIndexOrdinals_andSeedsOnlyAnEmptyPair() throws SQLException {
        var props = new JoxetteProperties();
        var entity = new EntityEntry();
        entity.setType("fixture");
        var source = new SourceMapping();
        source.setTopic("feed");
        List<SourceMapping.Matcher> matchers = new ArrayList<>();
        for (String label : Arrays.asList("marketSet", null, "resultSet")) {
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
                "1|null|value|$.null.fixtureId",
                "2|resultSet|value|$.resultSet.fixtureId");

        // A list changed through the API survives later starts untouched.
        repo.upsertSource("fixture", "feed", "entity_only",
                List.of(new MatcherConfig("resultSet", IdSource.KEY, null)));
        new ConfigRepository(conn, props).initialize();
        new ConfigRepository(conn, props).initialize();

        assertThat(rows()).containsExactly("0|resultSet|key|null");
    }

    @Test
    void bootstrapSeeding_aPairListedTwice_seedsTheFirstListOnly() throws SQLException {
        var props = props(source("feed", matcher("first", "value", "$.a")), source("feed", matcher("second", "key", null)));

        new ConfigRepository(conn, props).initialize();

        assertThat(rows()).containsExactly("0|first|value|$.a");
    }

    static Stream<Arguments> invalidYamlLists() {
        return Stream.of(
                Arguments.of("exact duplicate", List.of(matcher("a", "value", "$.a"), matcher("b", "value", "$.a"))),
                Arguments.of("legacy plural source", List.of(matcher("a", "headers", "h"))),
                Arguments.of("value without expression", List.of(matcher("a", "value", null))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidYamlLists")
    void bootstrapSeeding_skipsAnInvalidList_andSeedsTheOthers(String name, List<SourceMapping.Matcher> invalid)
            throws SQLException {
        var bad = new SourceMapping();
        bad.setTopic("feed");
        bad.setMatchers(invalid);
        var props = props(bad, source("other", matcher("ok", "key", null)));

        new ConfigRepository(conn, props).initialize();

        assertThat(rows()).isEmpty();
        assertThat(repo.listMatchers("fixture", "other")).hasSize(1);
    }

    private static JoxetteProperties props(SourceMapping... sources) {
        var props = new JoxetteProperties();
        var entity = new EntityEntry();
        entity.setType("fixture");
        entity.setSources(List.of(sources));
        props.getBootstrap().setEntities(List.of(entity));
        return props;
    }

    private static SourceMapping source(String topic, SourceMapping.Matcher... matchers) {
        var source = new SourceMapping();
        source.setTopic(topic);
        source.setMatchers(List.of(matchers));
        return source;
    }

    private static SourceMapping.Matcher matcher(String label, String source, String expression) {
        var m = new SourceMapping.Matcher();
        m.setMessageType(label);
        m.setSource(source);
        m.setExpression(expression);
        return m;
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
