package com.joxette.bench.data;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** The committed index plan loads into the product's config types: YAML or enum drift fails here, not in Task 4. */
class FixtureIndexTest {

    @Test
    void loadsTheSevenMatchersAndTwoIndexedFields() {
        FixtureIndex fx = FixtureIndex.load();

        assertThat(fx.topic()).isEqualTo("feed.betgenius.fixture.v1");
        assertThat(fx.entityType()).isEqualTo("fixture");
        assertThat(fx.matcherConfigs()).extracting(MatcherConfig::messageType).containsExactly(
                "fixture", "marketSet", "footballMatchSummary", "resultSet", "coverage", "footballMatchDetails",
                "multiSportMatchState");
        assertThat(fx.matcherConfigs()).allSatisfy(m -> {
            assertThat(m.idSource()).isEqualTo(IdSource.VALUE);
            assertThat(m.idExpression()).startsWith("$.");
        });
        assertThat(fx.indexedFieldConfigs()).extracting(IndexedFieldConfig::type)
                .containsExactly(IndexedFieldType.STRING, IndexedFieldType.LONG);
        assertThat(fx.indexedFieldConfigs()).extracting(IndexedFieldConfig::expression).containsExactly(
                "$.marketSet.markets.market[0].marketType.name", "$.marketSet.markets.market[0].id");
        assertThat(fx.indexedFieldConfigs()).allSatisfy(f -> assertThat(f.source()).isEqualTo(IdSource.VALUE));
    }
}
