package com.joxette.timeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.joxette.timeline.StreamSqlArmPredicatesTest.count;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The production instance ({@code new StreamSql()}) splits a general table's arms on the flat {@code ix_stamp} column:
 * arm I {@code (g.ix_stamp IN (S))}, arm F {@code (g.ix_stamp NOT IN (S) OR g.ix_stamp IS NULL)}, the exact complement.
 * Entity tables have no {@code ix_stamp}: their arms stay on {@code metadata.stamp}.
 */
class StreamSqlIxStampTest {

    static final IndexRead INDEX = StreamSqlGoldenTest.indexes().get("entities");
    static final String ARM_I = "(g.ix_stamp IN (CAST(? AS VARCHAR), CAST(? AS VARCHAR)))";
    static final String ARM_F = " AND (g.ix_stamp NOT IN (CAST(? AS VARCHAR), CAST(? AS VARCHAR)) OR g.ix_stamp IS NULL)";

    static Stream<Arguments> topicStatements() {
        ResolvedSource shop = StreamSqlGoldenTest.shop();
        StreamQuery q = StreamSqlGoldenTest.query("shop.orders,shop.payments", "json:$.status", "topic",
                new String[]{"only:json:$.status:LIVE", "only:entity:order:o-1"}, null);
        return Stream.of(
                Arguments.of("density", (Function<StreamSql, SqlQuery>) s -> s.density(shop, q, 60,
                        StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX)),
                Arguments.of("values", (Function<StreamSql, SqlQuery>) s -> s.values(shop, StreamSqlGoldenTest.SPORT,
                        q.serverFilters(), "", 50, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX)),
                Arguments.of("events", (Function<StreamSql, SqlQuery>) s -> s.events(shop, q, StreamSqlGoldenTest.CURSOR,
                        2001, null, StreamSqlGoldenTest.ROUTED, true, INDEX)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("topicStatements")
    void generalTablesSplitTheArmsOnIxStamp(String name, Function<StreamSql, SqlQuery> build) {
        SqlQuery ix = build.apply(new StreamSql());
        SqlQuery metadata = build.apply(new StreamSql().withArmPredicates(IndexArmPredicates.METADATA));

        assertThat(count(ix.sql(), ARM_I)).as("one arm I per topic").isEqualTo(2);
        assertThat(count(ix.sql(), ARM_F)).as("one arm F per topic").isEqualTo(2);
        assertThat(ix.sql()).doesNotContain("metadata.stamp").doesNotContain("metadata.skipped");
        // the same stamps bound in the same places
        assertThat(ix.params()).hasSameSizeAs(metadata.params()).isEqualTo(metadata.params());
    }

    static Stream<Arguments> entityStatements() {
        ResolvedSource entity = ResolvedSource.ofEntity("order", "o-1", 256, List.of("shop.orders"), Map.of())
                .withFilterBuckets(StreamSqlGoldenTest.BUCKETS);
        StreamQuery eq = StreamQuery.of(null, "order:o-1", null, "topic", null, new String[]{"only:json:$.status:LIVE"},
                null, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1);
        ResolvedSource type = ResolvedSource.ofEntityType("order", List.of("shop.orders"), Map.of())
                .withFilterBuckets(StreamSqlGoldenTest.BUCKETS);
        StreamQuery tq = StreamQuery.of(null, null, "order", null, null, new String[]{"only:json:$.status:LIVE"}, null,
                StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1);
        return Stream.of(
                Arguments.of("density entity=", (Function<StreamSql, SqlQuery>) s -> s.density(entity, eq, 60,
                        StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX)),
                Arguments.of("events entity=", (Function<StreamSql, SqlQuery>) s -> s.events(entity, eq, null, 2001, null,
                        StreamSqlGoldenTest.ROUTED, true, INDEX)),
                Arguments.of("density entityType=", (Function<StreamSql, SqlQuery>) s -> s.density(type, tq, 60,
                        StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX)),
                Arguments.of("values entityType=", (Function<StreamSql, SqlQuery>) s -> s.values(type,
                        StreamSqlGoldenTest.STATUS, tq.serverFilters(), "OP", 50, StreamSqlGoldenTest.T0,
                        StreamSqlGoldenTest.T1, INDEX)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("entityStatements")
    void entityTablesKeepMetadataArms(String name, Function<StreamSql, SqlQuery> build) {
        SqlQuery ix = build.apply(new StreamSql());
        SqlQuery metadata = build.apply(new StreamSql().withArmPredicates(IndexArmPredicates.METADATA));

        assertThat(ix.sql()).contains("metadata.stamp").doesNotContain("ix_stamp IN (").doesNotContain("ix_stamp NOT IN (");
        assertThat(ix.sql()).isEqualTo(metadata.sql());
        assertThat(ix.params()).isEqualTo(metadata.params());
    }

    /** Entity lanes: the general table's arms read ix_stamp, the entity-lane table's arm F keeps metadata.stamp. */
    @Test
    void entityLanesArmFOnTheEntityTableKeepsMetadata() {
        IndexRead lanesIndex = new IndexRead(List.of(StreamSqlGoldenTest.S1), Map.of(), List.of("order"), true, false);
        ResolvedSource lanes = StreamSqlGoldenTest.shop()
                .withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        StreamQuery q = StreamSqlGoldenTest.query("shop.orders,shop.payments", "entity:order", null, null, null);
        String sql = StreamSql.withDeferredLanesFromGeneral()
                .density(lanes, q, 60, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, lanesIndex).sql();
        assertThat(sql).contains("FROM lake.main.entity_order g WHERE topic IN (")
                .contains("NOT COALESCE((CAST(metadata.stamp AS VARCHAR) IN (");
    }
}
