package com.joxette.streams;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.IdSource;
import com.sol.engine.SolFieldRefs.Refs;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class SolFieldPlanTest {

    private static final IndexedFieldConfig SPORT =
            new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG);
    private static final Map<String, List<IndexedFieldConfig>> FIELDS = Map.of("A", List.of(SPORT), "B", List.of());

    record Case(Set<String> dims, boolean whole, boolean full, List<String> keys) {}

    static Stream<Case> cases() {
        return Stream.of(
                new Case(Set.of("status", "name", "ts", "offset"), false, false, List.of("status")),
                new Case(Set.of("value_raw", "status"), false, true, List.of("status")),
                new Case(Set.of("status", "ix_sportId", "ix_nope"), false, false, List.of("status")),
                new Case(Set.of("status"), true, true, List.of("status")),
                new Case(Set.of(), false, false, List.of()));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void previewPlanSplitsDims(Case c) {
        SolFieldPlan plan = SolFieldPlan.forPreview(new Refs(c.dims(), c.whole()), FIELDS);
        assertThat(plan.fullPayload()).isEqualTo(c.full());
        assertThat(plan.payloadKeys()).containsExactlyElementsOf(c.keys());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void replayPlanIsAlwaysFull(Case c) {
        assertThat(SolFieldPlan.forReplay(new Refs(c.dims(), c.whole()), FIELDS).fullPayload()).isTrue();
    }

    @Test
    void ixNamesResolvePerTopicAndUnknownIsAbsent() {
        SolFieldPlan plan = SolFieldPlan.forPreview(new Refs(Set.of("ix_sportId", "ix_nope"), false), FIELDS);
        assertThat(plan.ixByTopic()).containsOnlyKeys("A");
        assertThat(plan.ixByTopic().get("A")).containsOnlyKeys("ix_sportId");
        assertThat(plan.ixNames()).containsExactly("ix_sportId");
    }

    @Test
    void keyIsStableForSameRefs() {
        SolFieldPlan a = SolFieldPlan.forPreview(new Refs(Set.of("x", "y", "ix_sportId"), false), FIELDS);
        SolFieldPlan b = SolFieldPlan.forPreview(new Refs(Set.of("ix_sportId", "y", "x"), false), FIELDS);
        SolFieldPlan c = SolFieldPlan.forPreview(new Refs(Set.of("x"), false), FIELDS);
        assertThat(a.key()).isEqualTo(b.key()).isNotEqualTo(c.key());
        assertThat(SolFieldPlan.FULL.key()).isNotEqualTo(c.key());
    }

    @Test
    void fullHasNoIx() {
        assertThat(SolFieldPlan.FULL.fullPayload()).isTrue();
        assertThat(SolFieldPlan.FULL.ixByTopic()).isEmpty();
    }
}
