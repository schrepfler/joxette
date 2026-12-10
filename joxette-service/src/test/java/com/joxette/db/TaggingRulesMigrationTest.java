package com.joxette.db;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

/** Spec 9.1: a release-before-P2 topic_message_type_matchers keeps its evaluation order and labels. */
class TaggingRulesMigrationTest {

    Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        recreateLegacyTable("CHECK (id_source IN ('key', 'value', 'header'))");
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'Second', 'value', '$.s')");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'First', 'header', 'x-type')");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('b', 'Only', 'key', '')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    private void recreateLegacyTable(String idSourceCheck) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE topic_message_type_matchers");
            st.execute("""
                    CREATE TABLE topic_message_type_matchers (
                        topic VARCHAR NOT NULL, message_type VARCHAR NOT NULL, id_source VARCHAR NOT NULL %s,
                        id_expression VARCHAR NOT NULL, PRIMARY KEY (topic, message_type))""".formatted(idSourceCheck));
        }
    }

    @Test
    void theRebuildKeepsEvaluationOrderAndLabels_andIsIdempotent() throws Exception {
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        ConfigRepository repo = new ConfigRepository(conn, new JoxetteProperties());
        assertThat(repo.listTopicMatchers("a")).extracting(TopicMatcherConfig::messageType, TopicMatcherConfig::ordinal,
                TopicMatcherConfig::labelFrom, TopicMatcherConfig::idSource, TopicMatcherConfig::idExpression).containsExactly(
                tuple("Second", 0, LabelFrom.LITERAL, IdSource.VALUE, "$.s"),
                tuple("First", 1, LabelFrom.LITERAL, IdSource.HEADER, "x-type"));
        assertThat(repo.listTopicMatchers("b")).extracting(TopicMatcherConfig::ordinal).containsExactly(0);
        assertThat(repo.listAllTopicMatchers()).extracting(TopicMatcherConfig::id).doesNotContainNull().doesNotHaveDuplicates();
        assertThat(conn.getAutoCommit()).isTrue();
    }

    @Test
    void newRulesAfterTheRebuildGetFreshIds() throws Exception {
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        ConfigRepository repo = new ConfigRepository(conn, new JoxetteProperties());
        TopicMatcherConfig added = repo.insertTaggingRule("a",
                new TopicMatcherConfig("a", "Third", IdSource.VALUE, "$.t"), null);
        assertThat(added.ordinal()).isEqualTo(2);
        assertThat(repo.listAllTopicMatchers()).extracting(TopicMatcherConfig::id).doesNotHaveDuplicates().hasSize(4);
    }

    @Test
    void aFreshTableIsLeftAlone() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE topic_message_type_matchers");
            st.execute(SchemaManager.TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers"));
            st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, "
                    + "id_expression) VALUES ('c', 0, NULL, 'firstKey', 'value', NULL)");
        }
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        assertThat(new ConfigRepository(conn, new JoxetteProperties()).listTopicMatchers("c"))
                .extracting(TopicMatcherConfig::labelFrom).containsExactly(LabelFrom.FIRST_KEY);
    }

    @Test
    void aRowTheNewChecksRejectRollsTheWholeRebuildBack() throws Exception {
        recreateLegacyTable("");
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'Good', 'value', '$.g')");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'Bad', 'payload', '$.b')");
        }
        assertThatThrownBy(() -> SchemaManager.migrateTopicMessageTypeMatchers(conn)).isInstanceOf(SQLException.class);
        assertThat(conn.getAutoCommit()).isTrue();
        assertThat(SchemaManager.hasColumn(conn, "topic_message_type_matchers", "ordinal")).isFalse();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM topic_message_type_matchers")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(2);
        }
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT count(*) FROM information_schema.tables WHERE table_name = 'topic_message_type_matchers_v2'")) {
            rs.next();
            assertThat(rs.getInt(1)).isZero();
        }
    }

    @Test
    void theCheckTiesTheLabelToLabelFrom() throws Exception {
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        try (Statement st = conn.createStatement()) {
            assertThatThrownBy(() -> st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, "
                    + "id_source, id_expression) VALUES ('c', 0, 'x', 'value', 'value', '$.t')")).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, "
                    + "id_source, id_expression) VALUES ('c', 0, NULL, 'literal', 'value', '$.t')")).isInstanceOf(SQLException.class);
        }
    }
}
