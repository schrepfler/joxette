package com.joxette.streams;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicMode;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SolIndexFieldsTest {

    private static IndexedFieldConfig f(String name, String expr) {
        return new IndexedFieldConfig(name, IdSource.VALUE, expr, IndexedFieldType.LONG);
    }

    private SolIndexFields build(Map<String, List<IndexedFieldConfig>> fields, String... topics) throws SQLException {
        StampRegistry registry = new StampRegistry(() ->
                new StampRegistry.Snapshot(Map.of(), Map.of(), fields, Set.of()));
        ConfigRepository repo = mock(ConfigRepository.class);
        when(repo.listSources("order")).thenReturn(java.util.Arrays.stream(topics)
                .map(t -> new EntitySourceConfig("order", t, TopicMode.BOTH, List.of())).toList());
        return new SolIndexFields(registry, repo);
    }

    @Test
    void sameDefinitionMergesTopics() throws Exception {
        SolIndexFields s = build(Map.of("a", List.of(f("sportId", "$.s")), "b", List.of(f("sportId", "$.s")),
                "other", List.of(f("zzz", "$.z"))), "a", "b", "c");
        assertThat(s.fieldsByTopic("order")).containsOnlyKeys("a", "b");
        assertThat(s.describe("order")).singleElement().satisfies(d -> {
            assertThat(d.name()).isEqualTo("ix_sportId");
            assertThat(d.type()).isEqualTo("long");
            assertThat(d.source()).isEqualTo("value");
            assertThat(d.expression()).isEqualTo("$.s");
            assertThat(d.topics()).containsExactly("a", "b");
        });
    }

    @Test
    void differentDefinitionsStaySeparate() throws Exception {
        SolIndexFields s = build(Map.of("a", List.of(f("sportId", "$.s")), "b", List.of(f("sportId", "$.t"))), "a", "b");
        assertThat(s.describe("order")).extracting(SolIndexFields.SolIndexField::expression)
                .containsExactly("$.s", "$.t");
    }
}
