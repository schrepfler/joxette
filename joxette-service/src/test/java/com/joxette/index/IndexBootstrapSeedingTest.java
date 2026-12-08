package com.joxette.index;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IndexBootstrapSeedingTest {

    Connection conn;
    JoxetteProperties props;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        props = new JoxetteProperties();
        var topic = new JoxetteProperties.Bootstrap.TopicEntry();
        topic.setTopic("feed.v1");
        topic.setMode("both");
        topic.setIndexedFields(List.of(field("status", "value", "$.status", "string"),
                field("sportId", "value", "$.fixture.sportId", "long"),
                field("typeId", "header", "__TypeId__", "string")));
        var bad = new JoxetteProperties.Bootstrap.TopicEntry();
        bad.setTopic("feed.bad");
        bad.setIndexedFields(List.of(field("Bad", "value", "$.x", "string")));
        props.getBootstrap().setTopics(List.of(topic, bad));

        var entity = new JoxetteProperties.Bootstrap.EntityEntry();
        entity.setType("fixture");
        var source = new JoxetteProperties.Bootstrap.EntityEntry.SourceMapping();
        source.setTopic("feed.v1");
        source.setMode("both");
        source.setMatchers(List.of(matcher(null, "$.fixtureId"), matcher("nested", "$.fixture.id")));
        entity.setSources(new ArrayList<>(List.of(source)));
        props.getBootstrap().setEntities(List.of(entity));
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    static JoxetteProperties.Bootstrap.TopicEntry.IndexedFieldEntry field(String name, String source, String expression, String type) {
        var f = new JoxetteProperties.Bootstrap.TopicEntry.IndexedFieldEntry();
        f.setName(name);
        f.setSource(source);
        f.setExpression(expression);
        f.setType(type);
        return f;
    }

    static JoxetteProperties.Bootstrap.EntityEntry.SourceMapping.Matcher matcher(String label, String expression) {
        var m = new JoxetteProperties.Bootstrap.EntityEntry.SourceMapping.Matcher();
        m.setMessageType(label);
        m.setExpression(expression);
        return m;
    }

    @Test
    void seedsFieldsOnce_inListOrder_andSkipsAnInvalidTopic() throws Exception {
        IndexConfigRepository repo = new IndexConfigRepository(conn, props);
        repo.seedFromBootstrap();
        repo.replaceFields("feed.v1", List.of(new IndexedFieldConfig("status", com.joxette.management.IdSource.VALUE,
                "$.status", IndexedFieldType.STRING)));
        repo.seedFromBootstrap();   // the topic has fields now: nothing is re-seeded

        assertThat(repo.listFields("feed.v1")).extracting(IndexedFieldConfig::name).containsExactly("status");
        assertThat(repo.listFields("feed.bad")).isEmpty();
    }

    @Test
    void firstSeeding_keepsTheYamlOrder() throws Exception {
        new IndexConfigRepository(conn, props).seedFromBootstrap();
        assertThat(new IndexConfigRepository(conn, props).listFields("feed.v1")).extracting(IndexedFieldConfig::name)
                .containsExactly("status", "sportId", "typeId");
    }

    /** The same IndexValidation as the API: whatever it rejects is skipped, and the next topic is still seeded. */
    @ParameterizedTest
    @CsvSource({
            "status,value,$.a,string,STATUS,value,$.b,long,'case-insensitive collision'",
            "a,value,$..a,string,b,value,$.b,long,'recursive-descent path'",
            "a,header,'',string,b,value,$.b,long,'header without key'",
            "a,value,$.a,nope,b,value,$.b,long,'unknown type'"})
    void invalidLists_areSkippedWholeAndNeverFailBootstrap(String n1, String s1, String e1, String t1,
                                                           String n2, String s2, String e2, String t2, String why) throws Exception {
        var broken = new JoxetteProperties.Bootstrap.TopicEntry();
        broken.setTopic("feed.broken");
        broken.setIndexedFields(List.of(field(n1, s1, e1, t1), field(n2, s2, e2, t2)));
        var ok = new JoxetteProperties.Bootstrap.TopicEntry();
        ok.setTopic("feed.ok");
        ok.setIndexedFields(List.of(field("status", "value", "$.status", "string")));
        props.getBootstrap().setTopics(List.of(broken, ok));

        IndexConfigRepository repo = new IndexConfigRepository(conn, props);
        repo.seedFromBootstrap();

        assertThat(repo.listFields("feed.broken")).as(why).isEmpty();
        assertThat(repo.listFields("feed.ok")).hasSize(1);
    }

    @Test
    void tooManyMembers_countingTheTopicsEntityTypes_isSkipped() throws Exception {
        props.getIndex().setMaxMembers(3);   // feed.v1 feeds "fixture": 1 entity type + 3 fields > 3
        new IndexConfigRepository(conn, props).seedFromBootstrap();
        assertThat(new IndexConfigRepository(conn, props).listFields("feed.v1")).isEmpty();
    }

    @Test
    void aSiblingTopicsFieldWithAnotherType_isSkipped() throws Exception {
        var sibling = new JoxetteProperties.Bootstrap.TopicEntry();
        sibling.setTopic("feed.v2");
        sibling.setMode("both");
        sibling.setIndexedFields(List.of(field("sportId", "value", "$.sportId", "string")));
        var topics = new ArrayList<>(props.getBootstrap().getTopics());
        topics.add(sibling);
        props.getBootstrap().setTopics(topics);
        props.getBootstrap().getEntities().getFirst().getSources().add(sourceFor("feed.v2"));

        ConfigRepository config = new ConfigRepository(conn, props);
        config.initialize();
        IndexConfigRepository repo = new IndexConfigRepository(conn, props);
        repo.seedFromBootstrap();

        assertThat(repo.listFields("feed.v1")).hasSize(3);
        assertThat(repo.listFields("feed.v2")).isEmpty();
    }

    static JoxetteProperties.Bootstrap.EntityEntry.SourceMapping sourceFor(String topic) {
        var s = new JoxetteProperties.Bootstrap.EntityEntry.SourceMapping();
        s.setTopic(topic);
        s.setMode("both");
        s.setMatchers(new ArrayList<>(List.of(matcher(null, "$.fixtureId"))));
        return s;
    }

    @Test
    void aTopicWhoseFieldsWereDeletedAfterItsIndexWentLive_isNotReseeded() throws Exception {
        IndexConfigRepository repo = new IndexConfigRepository(conn, props);
        repo.seedFromBootstrap();
        var plan = TopicIndexPlan.build("feed.v1", List.of(), repo.listFields("feed.v1"));
        repo.registerStamp(plan.stamp(), plan.topic(), plan.canonicalConfig());   // what a router reload does
        repo.replaceFields("feed.v1", List.of());                                // the user deletes them

        new IndexConfigRepository(conn, props).seedFromBootstrap();               // restart

        assertThat(repo.listFields("feed.v1")).isEmpty();
    }

    @Test
    void aTopicAddedToYamlLater_isSeeded_whileAnEarlierOneStaysDeleted() throws Exception {
        IndexConfigRepository repo = new IndexConfigRepository(conn, props);
        repo.seedFromBootstrap();
        var plan = TopicIndexPlan.build("feed.v1", List.of(), repo.listFields("feed.v1"));
        repo.registerStamp(plan.stamp(), plan.topic(), plan.canonicalConfig());
        repo.replaceFields("feed.v1", List.of());
        var added = new JoxetteProperties.Bootstrap.TopicEntry();
        added.setTopic("feed.new");
        added.setIndexedFields(List.of(field("status", "value", "$.status", "string")));
        var topics = new ArrayList<>(props.getBootstrap().getTopics());
        topics.add(added);
        props.getBootstrap().setTopics(topics);

        new IndexConfigRepository(conn, props).seedFromBootstrap();

        assertThat(repo.listFields("feed.v1")).isEmpty();
        assertThat(repo.listFields("feed.new")).hasSize(1);
    }

    @Test
    void anEntityOnlyStamp_doesNotBlockSeedingYamlFields_onUpgrade() throws Exception {
        IndexConfigRepository repo = new IndexConfigRepository(conn, props);
        var plan = TopicIndexPlan.build("feed.v1", List.of(new TopicIndexPlan.EntityRule("fixture", List.of())), List.of());
        repo.registerStamp(plan.stamp(), plan.topic(), plan.canonicalConfig());   // release A: entity-only stamp

        repo.seedFromBootstrap();

        assertThat(repo.listFields("feed.v1")).hasSize(3);
    }

    @Test
    void matchers_areSeededWithOrdinals_optionalLabels_andOnlyOnce() throws Exception {
        ConfigRepository config = new ConfigRepository(conn, props);
        config.initialize();
        config.initialize();

        List<MatcherConfig> matchers = config.listMatchers("fixture", "feed.v1");
        assertThat(matchers).extracting(MatcherConfig::ordinal).containsExactly(0, 1);
        assertThat(matchers).extracting(MatcherConfig::messageType).containsExactly(null, "nested");
    }
}
