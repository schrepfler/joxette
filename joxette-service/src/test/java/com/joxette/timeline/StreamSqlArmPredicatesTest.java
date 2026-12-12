package com.joxette.timeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link IndexArmPredicates}: the arm I / arm F conditions and an optional base-scan restriction as a strategy. The
 * production default ({@link IndexArmPredicates#IX_STAMP}) differs from {@link IndexArmPredicates#METADATA} (the golden's
 * statements) only in the general tables' arm conditions; another strategy replaces both arms.
 */
class StreamSqlArmPredicatesTest {

    static final IndexRead INDEX = StreamSqlGoldenTest.indexes().get("entities");

    static Stream<StreamSqlGoldenTest.Case> cases() {
        return StreamSqlGoldenTest.cases().stream();
    }

    static final Pattern IX_ARM_I = Pattern.compile("\\(g\\.ix_stamp IN \\(((?:(?:, )?CAST\\(\\? AS VARCHAR\\))+)\\)\\)");
    static final Pattern IX_ARM_F = Pattern.compile(
            " AND \\(g\\.ix_stamp NOT IN \\(((?:(?:, )?CAST\\(\\? AS VARCHAR\\))+)\\) OR g\\.ix_stamp IS NULL\\)");

    /** The default's ix_stamp arms written back as METADATA's: the rest of every statement, and its parameters, agree. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void defaultDiffersFromMetadataOnlyInTheGeneralTablesArms(StreamSqlGoldenTest.Case c) {
        SqlQuery ix = c.build().apply(c.base());
        SqlQuery metadata = c.build().apply(c.base().withArmPredicates(IndexArmPredicates.METADATA));
        String back = IX_ARM_F.matcher(ix.sql()).replaceAll(m -> Matcher.quoteReplacement(
                " AND NOT COALESCE((CAST(metadata.stamp AS VARCHAR) IN (" + m.group(1) + ") AND metadata.skipped IS NULL), FALSE)"));
        back = IX_ARM_I.matcher(back).replaceAll(m -> Matcher.quoteReplacement(
                "(CAST(metadata.stamp AS VARCHAR) IN (" + m.group(1) + ") AND metadata.skipped IS NULL)"));
        assertThat(back).isEqualTo(metadata.sql());
        assertThat(ix.params()).isEqualTo(metadata.params());
        assertThat(count(ix.sql(), " AND (g.ix_stamp NOT IN (")).as("one arm F per arm I")
                .isEqualTo(count(ix.sql(), "(g.ix_stamp IN ("));
    }

    @Test
    void defaultsMatchTheGoldenThroughTheStrategy() throws IOException {
        Function<StreamSqlGoldenTest.Case, StreamSql> viaMetadata = c -> c.base().withArmPredicates(IndexArmPredicates.METADATA);
        assertThat(StreamSqlGoldenTest.renderAll(viaMetadata)).isEqualTo(StreamSqlGoldenTest.golden());
    }

    /** Arm I {@code X_I(<stamps>)}, arm F {@code AND X_F(<stamps>)}, each stamp bound. */
    static final IndexArmPredicates MARKERS = new IndexArmPredicates() {
        @Override
        public void armI(ArmSql s, List<String> stamps, String topic) {
            s.text("X_I(");
            for (int i = 0; i < stamps.size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", stamps.get(i));
            }
            s.text(")");
        }

        @Override
        public void armF(ArmSql s, List<String> stamps, String topic) {
            s.text(" AND X_F(");
            for (int i = 0; i < stamps.size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", stamps.get(i));
            }
            s.text(")");
        }
    };

    @Test
    void customPredicatesReplaceBothArms() {
        StreamQuery q = StreamSqlGoldenTest.query("shop.orders,shop.payments", "json:$.status", "topic",
                new String[]{"only:json:$.status:LIVE"}, null);
        SqlQuery def = new StreamSql().withArmPredicates(IndexArmPredicates.METADATA).density(StreamSqlGoldenTest.shop(), q, 60, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX);
        SqlQuery custom = new StreamSql().withArmPredicates(MARKERS)
                .density(StreamSqlGoldenTest.shop(), q, 60, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX);

        assertThat(custom.sql()).doesNotContain("metadata.stamp").doesNotContain("metadata.skipped")
                .doesNotContain("NOT COALESCE(");
        assertThat(count(custom.sql(), "X_I(")).isEqualTo(2);    // one per topic's arm I
        assertThat(count(custom.sql(), " AND X_F(")).isEqualTo(2);
        // same stamps bound in the same places: the parameter lists are equal (2 stamps per arm either way)
        assertThat(custom.params()).isEqualTo(def.params());
        // the rest of the statement is untouched
        String normalized = def.sql()
                .replace(" AND NOT COALESCE((CAST(metadata.stamp AS VARCHAR) IN (CAST(? AS VARCHAR), CAST(? AS VARCHAR))"
                        + " AND metadata.skipped IS NULL), FALSE)", " AND X_F(CAST(? AS VARCHAR), CAST(? AS VARCHAR))")
                .replace("(CAST(metadata.stamp AS VARCHAR) IN (CAST(? AS VARCHAR), CAST(? AS VARCHAR)) AND metadata.skipped IS NULL)",
                        "X_I(CAST(? AS VARCHAR), CAST(? AS VARCHAR))");
        assertThat(custom.sql()).isEqualTo(normalized);
    }

    @Test
    void customPredicatesReachUnattributedAndDeferredLanes() {
        IndexRead lanesIndex = new IndexRead(List.of(StreamSqlGoldenTest.S1), Map.of(), List.of("order"), true, false);
        ResolvedSource lanes = StreamSqlGoldenTest.shop()
                .withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        StreamQuery q = StreamSqlGoldenTest.query("shop.orders,shop.payments", "entity:order", null, null, null);
        StreamSql deferred = StreamSql.withDeferredLanesFromGeneral().withArmPredicates(MARKERS);

        String density = deferred.density(lanes, q, 60, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, lanesIndex).sql();
        assertThat(density).doesNotContain("metadata.stamp").contains("X_I(").contains(" AND X_F(");
        String unattributed = deferred.unattributed(lanes, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, lanesIndex).sql();
        assertThat(unattributed).doesNotContain("metadata.stamp").contains("COALESCE(X_I(");
    }

    /** {@code AND R_TEST(<topic or entity>)}: one per base scan. */
    static final IndexArmPredicates RESTRICTED = new IndexArmPredicates() {
        @Override
        public void armI(ArmSql s, List<String> stamps, String topic) {
            METADATA.armI(s, stamps, topic);
        }

        @Override
        public void armF(ArmSql s, List<String> stamps, String topic) {
            METADATA.armF(s, stamps, topic);
        }

        @Override
        public void baseRestriction(ArmSql s, String topic) {
            s.text(" AND R_TEST(");
            if (topic == null) s.text("NULL");
            else s.param("CAST(? AS VARCHAR)", topic);
            s.text(")");
        }
    };

    static Stream<Object[]> restrictionCases() {
        List<Object[]> out = new ArrayList<>();
        StreamQuery q = StreamSqlGoldenTest.query("shop.orders,shop.payments", "json:$.status", null,
                new String[]{"only:json:$.status:LIVE", "only:entity:order:o-1"}, null);
        for (Map.Entry<String, IndexRead> ix : StreamSqlGoldenTest.indexes().entrySet()) {
            boolean arms = ix.getValue().active();
            int scans = arms ? 4 : 2;   // two topics, each one scan or two arms
            IndexRead index = ix.getValue();
            out.add(new Object[]{"density/" + ix.getKey(), scans,
                    (Function<StreamSql, SqlQuery>) s -> s.density(StreamSqlGoldenTest.shop(), q, 60,
                            StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, index)});
            out.add(new Object[]{"values/" + ix.getKey(), scans,
                    (Function<StreamSql, SqlQuery>) s -> s.values(StreamSqlGoldenTest.shop(), StreamSqlGoldenTest.STATUS,
                            q.serverFilters(), "", 50, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, index)});
            out.add(new Object[]{"events/" + ix.getKey(), scans,
                    (Function<StreamSql, SqlQuery>) s -> s.events(StreamSqlGoldenTest.shop(), q, StreamSqlGoldenTest.CURSOR,
                            2001, null, StreamSqlGoldenTest.ROUTED, false, index)});
        }
        return out.stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("restrictionCases")
    void baseRestrictionIsAndedToEveryBaseScan(String name, int scans, Function<StreamSql, SqlQuery> build) {
        SqlQuery plain = build.apply(new StreamSql().withArmPredicates(IndexArmPredicates.METADATA));
        SqlQuery restricted = build.apply(new StreamSql().withArmPredicates(RESTRICTED));

        assertThat(count(restricted.sql(), " AND R_TEST(")).isEqualTo(scans);
        assertThat(count(restricted.sql(), " FROM lake.main.general_")).isEqualTo(scans);
        // each restriction binds its scan's own topic, and removing the restrictions gives back the default statement
        assertThat(count(restricted.sql(), " AND R_TEST(CAST(? AS VARCHAR))")).isEqualTo(scans);
        assertThat(restricted.sql().replace(" AND R_TEST(CAST(? AS VARCHAR))", "")).isEqualTo(plain.sql());
        assertThat(restricted.params()).hasSize(plain.params().size() + scans);
    }

    @Test
    void baseRestrictionOnEntityTablesGetsNoTopic() {
        ResolvedSource type = ResolvedSource.ofEntityType("order", List.of("shop.orders"), Map.of());
        StreamQuery q = StreamQuery.of(null, null, "order", null, null, null, null, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1);
        String sql = new StreamSql().withArmPredicates(RESTRICTED)
                .density(type, q, 60, StreamSqlGoldenTest.T0, StreamSqlGoldenTest.T1, INDEX).sql();
        assertThat(count(sql, " AND R_TEST(NULL)")).isEqualTo(2);
    }

    static int count(String text, String needle) {
        Matcher m = Pattern.compile(Pattern.quote(needle)).matcher(text);
        int n = 0;
        while (m.find()) n++;
        return n;
    }
}
