package com.joxette.bench.query;

import com.joxette.bench.BenchStore;
import com.joxette.bench.LatencyProfile;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.data.Tier;
import com.joxette.bench.lake.BenchRouting;
import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.lake.LakeBuilder;
import com.joxette.bench.lake.Layout;
import com.joxette.bench.query.BenchCase.FilterKind;
import com.joxette.bench.query.BenchCase.Frequency;
import com.joxette.bench.query.BenchCase.QueryKind;
import com.joxette.bench.query.BenchCase.Window;
import com.joxette.timeline.IndexArmPredicates;
import com.joxette.timeline.IndexRead;
import com.joxette.timeline.ResolvedSource;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamCursor;
import com.joxette.timeline.StreamDimension;
import com.joxette.timeline.StreamFilter;
import com.joxette.timeline.StreamQuery;
import com.joxette.timeline.StreamSql;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link CaseRunner} and {@link QueryFactory} on S0 under P0: cold runs are cold (Review Focus 2), a wrong answer is
 * recorded and the run goes on (Review Focus 5), every layout gives L0's answer for every query (L2's flat stamp, L3's
 * lookup restriction), and L2's arms are safe on an entity table.
 */
@Tag("benchmark")
class CaseRunnerTest {

    static final Instant END = Instant.parse("2026-12-01T00:30:00Z");

    @TempDir static Path dir;
    static BenchStore store;
    static CaseRunner runner;
    static final QueryFactory FACTORY = new QueryFactory();
    static final Map<Layout, BuiltLake> LAKES = new EnumMap<>(Layout.class);
    /** The picked values per (frequency, window), from the L0 data. */
    static final Map<String, Map<FilterKind, String>> VALUES = new LinkedHashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        store = BenchStore.start();
        LakeBuilder builder = new LakeBuilder(store, dir, LakeBuilder.committedProfile());
        SyntheticGenerator gen = new SyntheticGenerator(LakeBuilder.committedProfile(), 42L, END);
        for (Layout layout : List.of(Layout.L3, Layout.L1)) {
            BuiltLake lake = builder.build(layout, "s0", () -> gen.generate(Tier.S0));
            LAKES.put(layout, lake);
            if (layout == Layout.L3) LAKES.put(Layout.L0, lake);
            if (layout == Layout.L1) {
                LAKES.put(Layout.L2, lake);
                LAKES.put(Layout.L2P, lake);
            }
        }
        runner = new CaseRunner(store);
        ValuePicker picker = new ValuePicker();
        try (Connection c = runner.connect(LAKES.get(Layout.L0))) {
            for (Frequency f : Frequency.values()) {
                for (Window w : Window.values()) {
                    Map<FilterKind, String> v = new EnumMap<>(FilterKind.class);
                    for (FilterKind k : List.of(FilterKind.ONLY_ENTITY, FilterKind.ONLY_STRING, FilterKind.ONLY_LONG)) {
                        picker.pick(c, LAKES.get(Layout.L0), k, f, w).ifPresent(p -> v.put(k, p.value()));
                    }
                    VALUES.put(f + "/" + w, v);
                }
            }
        }
    }

    @AfterAll
    static void tearDown() {
        try {
            if (runner != null) runner.close();
        } finally {
            if (store != null) store.close();
        }
    }

    static BenchCase c(Layout l, QueryKind k, FilterKind f, Frequency fr, Window w) {
        return new BenchCase(l, "s0", "fresh", LatencyProfile.P0, k, f, fr, w);
    }

    static Map<FilterKind, String> values(Frequency f, Window w) {
        return f == null ? Map.of() : VALUES.get(f + "/" + w);
    }

    static void print(CaseRunner.CaseResult r) {
        System.out.printf("[case] %s %s %s %s %s %s: %s median %.1f ms [%.1f, %.1f] p90 %.1f (%d runs) %s; %s%n",
                r.c().layout(), r.c().kind(), r.c().filter(), r.c().frequency(), r.c().window(), r.phase(),
                r.time().stable() ? "stable" : "unstable", r.time().median(), r.time().lo(), r.time().hi(), r.time().p90(),
                r.samplesMs().size(), r.io(), r.status());
    }

    @ParameterizedTest(name = "{0} {1}")
    @org.junit.jupiter.params.provider.CsvSource({"L0, NONE", "L1, NONE", "L2, NONE", "L2P, NONE", "L3, NONE",
            "L0, ONLY_STRING", "L1, ONLY_STRING", "L3, ONLY_STRING"})
    void twoColdRunsOfAnEventsCaseMakeTheSameStoreReads(Layout layout, FilterKind filter) throws Exception {
        Frequency f = filter == FilterKind.NONE ? null : Frequency.MEDIUM;
        BenchCase c0 = c(Layout.L0, QueryKind.EVENTS_FIRST, filter, f, Window.H6);
        Map<FilterKind, String> v = values(f, Window.H6);
        if (runner.reference(c0).isEmpty()) runner.cold(c0, LAKES.get(Layout.L0), FACTORY.build(c0, LAKES.get(Layout.L0), v));
        BenchCase c = c0.withLayout(layout);
        BenchQuery q = FACTORY.build(c, LAKES.get(layout), v);
        assertThat(q.readsLookup()).isEqualTo(layout == Layout.L3 && filter != FilterKind.NONE);

        CaseRunner.CaseResult first = runner.cold(c, LAKES.get(layout), q);
        CaseRunner.CaseResult second = runner.cold(c, LAKES.get(layout), q);
        print(first);
        print(second);

        assertThat(first.status()).isEqualTo("ok");
        assertThat(second.status()).isEqualTo("ok");
        assertThat(first.io().readRequests()).as("store reads").isPositive();
        assertThat(first.io().filesOpened()).isPositive();
        assertThat(first.io().httpGets()).isPositive();
        assertThat(second.io().readRequests()).as("a second cold run reads as much as the first")
                .isEqualTo(first.io().readRequests());
        assertThat(second.io().filesOpened()).isEqualTo(first.io().filesOpened());
        assertThat(second.io().httpGets()).isEqualTo(first.io().httpGets());
        assertThat(first.io().rowGroupsTouched()).as("row groups touched").isPositive();
        assertThat(second.io().rowGroupsTouched()).isEqualTo(first.io().rowGroupsTouched());
        assertThat(second.io().dataBytes() + second.io().footerBytes())
                .isEqualTo(first.io().dataBytes() + first.io().footerBytes());
        if (filter == FilterKind.NONE) assertThat(first.fp().rows()).isEqualTo(QueryFactory.EVENTS_PAGE + 1);
        else assertThat(first.fp().rows()).isPositive();
    }

    @Test
    void aTamperedAnswerIsAMismatchAndTheRunnerGoesOn() throws Exception {
        Map<FilterKind, String> v = values(Frequency.MEDIUM, Window.H6);
        BenchCase c0 = c(Layout.L0, QueryKind.DENSITY, FilterKind.ONLY_STRING, Frequency.MEDIUM, Window.H6);
        CaseRunner.CaseResult l0 = runner.cold(c0, LAKES.get(Layout.L0), FACTORY.build(c0, LAKES.get(Layout.L0), v));
        assertThat(l0.status()).isEqualTo("ok");
        assertThat(l0.fp().rows()).isPositive();

        BenchCase c1 = c0.withLayout(Layout.L1);
        BenchQuery tampered = FACTORY.build(c1, LAKES.get(Layout.L1), v).map(q -> {
            assertThat(q.sql()).contains(" WHERE TRUE AND kafka_timestamp");
            return new SqlQuery(q.sql().replaceFirst(" WHERE TRUE AND kafka_timestamp", " WHERE TRUE AND false AND kafka_timestamp"),
                    q.params());
        });
        CaseRunner.CaseResult bad = runner.cold(c1, LAKES.get(Layout.L1), tampered);
        CaseRunner.CaseResult badWarm = runner.warm(c1, LAKES.get(Layout.L1), tampered);
        CaseRunner.CaseResult good = runner.cold(c1, LAKES.get(Layout.L1), FACTORY.build(c1, LAKES.get(Layout.L1), v));
        print(bad);
        print(badWarm);

        assertThat(bad.status()).isEqualTo("mismatch:" + l0.fp().hash() + "/" + bad.fp().hash());
        assertThat(bad.fp()).isNotEqualTo(l0.fp());
        assertThat(badWarm.status()).isEqualTo(bad.status());
        assertThat(badWarm.samplesMs()).as("a mismatched warm case stops after one measured run").hasSize(1);
        assertThat(good.status()).isEqualTo("ok");
        assertThat(good.fp()).isEqualTo(l0.fp());
    }

    @ParameterizedTest
    @EnumSource(value = Layout.class, names = {"L0", "L1", "L2", "L2P", "L3"})
    void warmRunsRepeatUntilStableOrTwentyFive(Layout layout) throws Exception {
        BenchCase c0 = c(Layout.L0, QueryKind.VALUES, FilterKind.ONLY_ENTITY, Frequency.RARE, Window.H6);
        Map<FilterKind, String> v = values(Frequency.RARE, Window.H6);
        if (runner.reference(c0).isEmpty()) runner.cold(c0, LAKES.get(Layout.L0), FACTORY.build(c0, LAKES.get(Layout.L0), v));
        BenchCase c = c0.withLayout(layout);
        CaseRunner.CaseResult r = runner.warm(c, LAKES.get(layout), FACTORY.build(c, LAKES.get(layout), v));
        CaseRunner.CaseResult cold = runner.cold(c, LAKES.get(layout), FACTORY.build(c, LAKES.get(layout), v));
        print(r);
        print(cold);

        assertThat(r.status()).isEqualTo("ok");
        assertThat(r.phase()).isEqualTo(CaseRunner.WARM);
        assertThat(r.samplesMs()).hasSizeBetween(NoiseRule.MIN_RUNS, NoiseRule.MAX_RUNS);
        assertThat(r.time().stable() || r.samplesMs().size() == NoiseRule.MAX_RUNS).isTrue();
        assertThat(r.time()).isEqualTo(NoiseRule.evaluate(r.samplesMs()));
        assertThat(cold.status()).isEqualTo("ok");
        assertThat(cold.samplesMs()).hasSize(1);
        assertThat(cold.time().stable()).isFalse();
    }

    @Test
    void aNonL0CaseWithoutReferenceIsUnchecked() throws Exception {
        BenchCase c = c(Layout.L1, QueryKind.DENSITY, FilterKind.NONE, null, Window.M15).withKind(QueryKind.DENSITY);
        BenchCase unseen = new BenchCase(Layout.L1, "s0-other", "fresh", LatencyProfile.P0, c.kind(), c.filter(), null, c.window());
        BuiltLake l1 = LAKES.get(Layout.L1);
        BuiltLake relabelled = new BuiltLake(l1.layout(), "s0-other", l1.state(), l1.catalogFile(), l1.dataPath(), l1.topic(),
                l1.stamps(), l1.plan(), l1.newest(), l1.registry());
        assertThat(runner.cold(unseen, relabelled, FACTORY.build(unseen, relabelled, Map.of())).status())
                .isEqualTo("unchecked:no L0 reference");
    }

    /**
     * Every query of the matrix on S0, every layout against L0 (controller ruling 2: L3's restriction never changes an
     * answer; L2's flat stamp neither), and L0 read on the production writer's lake (routing mode's L0) too. L2 follows
     * production's routing: only density and values arm. One execution per statement on one connection per lake.
     */
    @Test
    void everyLayoutGivesL0sAnswerForEveryQuery() throws Exception {
        Map<Layout, Connection> conns = new EnumMap<>(Layout.class);
        int compared = 0;
        int skipped = 0;
        int empty = 0;
        int restricted = 0;
        List<String> mismatches = new ArrayList<>();
        Map<QueryKind, Integer> l2Arms = new EnumMap<>(QueryKind.class);
        List<String> l2WithoutIxStamp = new ArrayList<>();
        Connection shared = null;
        try {
            for (Layout l : List.of(Layout.L0, Layout.L1, Layout.L2, Layout.L2P, Layout.L3)) conns.put(l, runner.connect(LAKES.get(l)));
            shared = runner.connect(LAKES.get(Layout.L1));
            for (QueryKind kind : QueryKind.values()) {
                for (FilterKind filter : FilterKind.values()) {
                    for (Frequency f : filter == FilterKind.NONE ? new Frequency[] {null} : Frequency.values()) {
                        for (Window w : Window.values()) {
                            Map<FilterKind, String> v = values(f, w);
                            if (filter != FilterKind.NONE && !v.containsKey(filter.valueKind())) {
                                skipped++;
                                continue;
                            }
                            BenchCase c0 = c(Layout.L0, kind, filter, f, w);
                            StreamCursor after = null;
                            if (kind == QueryKind.EVENTS_NEXT) {
                                Optional<StreamCursor> cur = FACTORY.cursorAfterFirstPage(conns.get(Layout.L0), c0,
                                        LAKES.get(Layout.L0), v);
                                if (cur.isEmpty()) {
                                    skipped++;
                                    continue;
                                }
                                after = cur.get();
                            }
                            ResultCheck.Fingerprint ref = execute(conns.get(Layout.L0),
                                    FACTORY.build(c0, LAKES.get(Layout.L0), v, after));
                            if (ref.rows() == 0) empty++;
                            ResultCheck.Fingerprint onShared = execute(shared, FACTORY.build(c0, LAKES.get(Layout.L1), v, after));
                            compared++;
                            if (!onShared.equals(ref)) {
                                mismatches.add("L0 on the L1 lake " + c0.referenceKey() + ": " + ref + " vs " + onShared);
                            }
                            for (Layout l : List.of(Layout.L1, Layout.L2, Layout.L2P, Layout.L3)) {
                                BenchQuery q = FACTORY.build(c0.withLayout(l), LAKES.get(l), v, after);
                                if (q.readsLookup()) restricted++;
                                if (l == Layout.L2 || l == Layout.L2P) {
                                    String text = q.resolve(conns.get(l)).sql();
                                    if (text.contains(QueryFactory.IX_STAMP_ARM_I)) l2Arms.merge(kind, 1, Integer::sum);
                                    if (text.contains("metadata.skipped IS NULL")) l2WithoutIxStamp.add(l + " " + c0.referenceKey());
                                }
                                ResultCheck.Fingerprint fp = execute(conns.get(l), q);
                                compared++;
                                if (!fp.equals(ref)) mismatches.add(l + " " + c0.referenceKey() + ": " + ref + " vs " + fp);
                            }
                        }
                    }
                }
            }
        } finally {
            for (Connection c : conns.values()) c.close();
            if (shared != null) shared.close();
        }
        System.out.printf("[matrix] %d statements compared with L0, %d L3 statements read the lookup, %d cases without a "
                + "value or second page, %d with an empty answer%n", compared, restricted, skipped, empty);
        assertThat(mismatches).isEmpty();
        assertThat(l2WithoutIxStamp).as("L2 statements with METADATA's arms").isEmpty();
        assertThat(l2Arms).as("L2/L2P statements with ix_stamp arms, by kind (production arms density and values only)")
                .containsOnlyKeys(QueryKind.DENSITY, QueryKind.VALUES)
                .allSatisfy((k, n) -> assertThat(n).as("%s", k).isPositive());
        System.out.printf("[matrix] L2/L2P statements with ix_stamp arms: %s%n", l2Arms);
        assertThat(compared).isGreaterThan(200);
        assertThat(restricted).isGreaterThan(20);
    }

    /**
     * On the production writer's lake, L0 (every row through the router) and L2 (ingest-time routes from
     * {@code ix_entities} where the stamp is trusted) attribute every events row to the same entity, as
     * {@code StreamService.toEvent} would. Each side uses the attribution its query was built with, whose index flag is
     * the resolver's {@code withMetadata}: L2 answers from the index unfiltered, but an {@code only} filter takes the
     * reads-off statement and the router.
     */
    @ParameterizedTest
    @EnumSource(value = FilterKind.class, names = {"NONE", "ONLY_STRING", "ONLY_ENTITY"})
    void l0AndL2AttributeEveryEventRowAlike(FilterKind filter) throws Exception {
        BuiltLake lake = LAKES.get(Layout.L1);
        Frequency f = filter == FilterKind.NONE ? null : Frequency.MEDIUM;
        Map<FilterKind, String> v = values(f, Window.H6);
        BenchCase c0 = c(Layout.L0, QueryKind.EVENTS_FIRST, filter, f, Window.H6);
        BenchQuery q0 = FACTORY.build(c0, lake, v);
        BenchQuery q2 = FACTORY.build(c0.withLayout(Layout.L2), lake, v);
        assertThat(q0.attribution().fromIndex()).as("L0 reads off").isFalse();
        EventAttribution a2 = q2.attribution();
        boolean onlyFilter = filter != FilterKind.NONE;
        assertThat(a2.fromIndex()).as("L2 withMetadata").isEqualTo(!onlyFilter);
        if (a2.fromIndex()) {
            assertThat(a2.resolve().byStamp()).as("trusted stamps").containsOnlyKeys(lake.stamps());
        }
        Map<String, String> l0 = attributions(lake, q0, q0.attribution());
        Map<String, String> l2 = attributions(lake, q2, a2);
        assertThat(l0).isNotEmpty();
        assertThat(l0.values()).as("attributed rows").anyMatch(e -> !e.equals("-"));
        assertThat(l2).isEqualTo(l0);
    }

    /** position → {@code type:id} (or "-") of every row of {@code q}, attributed by {@code a}. */
    static Map<String, String> attributions(BuiltLake lake, BenchQuery q, EventAttribution a) throws Exception {
        Map<String, String> out = new LinkedHashMap<>();
        try (Connection conn = runner.connect(lake)) {
            SqlQuery sql = q.resolve(conn);
            com.joxette.timeline.IndexReadResolver.Attribution resolved = a.resolve();
            try (PreparedStatement ps = conn.prepareStatement(sql.sql())) {
                sql.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        com.joxette.timeline.StreamEntityRef e = a.entity(rs, resolved);
                        out.put(rs.getInt("kafka_partition") + "/" + rs.getLong("kafka_offset"),
                                e == null ? "-" : e.type() + ":" + e.id());
                    }
                }
            }
        }
        return out;
    }

    @Test
    void theLookupRestrictsTheScanAndAValueItDoesNotHoldReadsNothing() throws Exception {
        BuiltLake l3 = LAKES.get(Layout.L3);
        Map<FilterKind, String> v = values(Frequency.RARE, Window.H6);
        try (Connection conn = runner.connect(l3)) {
            LookupRestriction.Request req = new LookupRestriction.Request(l3.topic(), "entity:fixture",
                    v.get(FilterKind.ONLY_ENTITY), Window.H6.from(l3.newest()), Window.H6.to(l3.newest()));
            LookupRestriction r = LookupRestriction.read(conn, req);
            assertThat(r.ranges()).isNotEmpty().hasSizeLessThanOrEqualTo(LookupRestriction.MAX_RANGES);
            BenchCase c = c(Layout.L3, QueryKind.EVENTS_FIRST, FilterKind.ONLY_ENTITY, Frequency.RARE, Window.H6);
            SqlQuery sql = FACTORY.build(c, l3, v).resolve(conn);
            assertThat(sql.sql()).contains("recorded_at >= make_timestamptz(").contains("kafka_offset BETWEEN");

            Map<FilterKind, String> absent = Map.of(FilterKind.ONLY_ENTITY, "no-such-fixture");
            assertThat(LookupRestriction.read(conn, new LookupRestriction.Request(l3.topic(), "entity:fixture",
                    "no-such-fixture", req.from(), req.to())).ranges()).isEmpty();
            SqlQuery none = FACTORY.build(c, l3, absent).resolve(conn);
            assertThat(none.sql()).contains(" AND FALSE");
            assertThat(execute(conn, BenchQuery.of(none)).rows()).isZero();
        }
    }

    /**
     * Controller ruling 1: {@code ix_stamp} exists only on the general table. An entity-source statement with an active
     * index read and {@link IndexArmPredicates#IX_STAMP} runs on the L2 lake (its entity arms fall back to METADATA's) and gives
     * the answer of the same statement with METADATA's arms and without the index.
     */
    @ParameterizedTest
    @EnumSource(value = QueryKind.class, names = {"DENSITY", "VALUES", "EVENTS_FIRST"})
    void l2ArmsAreSafeOnAnEntitySource(QueryKind kind) throws Exception {
        BuiltLake l2 = LAKES.get(Layout.L2);
        QueryFactory.Fields fields = QueryFactory.Fields.of(l2.plan());
        String id = values(Frequency.MEDIUM, Window.H6).get(FilterKind.ONLY_ENTITY);
        if (id == null) id = values(Frequency.RARE, Window.H6).get(FilterKind.ONLY_ENTITY);
        ResolvedSource src = ResolvedSource.ofEntity("fixture", id, BenchRouting.ENTITY_BUCKETS, List.of(l2.topic()),
                Map.of(l2.topic(), false));
        String stringValue = values(Frequency.MEDIUM, Window.H6).get(FilterKind.ONLY_STRING);
        StreamDimension dim = fields.stringDim();
        String filter = "hide:" + dim.wire() + ":" + stringValue;
        IndexRead ix = new IndexRead(l2.stamps(), Map.of(dim, IndexRead.fieldMember(fields.stringField().name())),
                List.of(), false, false);
        assertThat(ix.active()).isTrue();
        Instant from = Window.H6.from(l2.newest());
        Instant to = Window.H6.to(l2.newest());
        java.util.function.BiFunction<StreamSql, IndexRead, SqlQuery> build = (sql, read) -> switch (kind) {
            case DENSITY -> sql.density(src, StreamQuery.of(null, "fixture:" + src.entity().id(), null, dim.wire(), null,
                    new String[] {filter}, null, from, to), 60, StreamSqlTimes.floor(from), StreamSqlTimes.ceil(to), read);
            case VALUES -> sql.values(src, dim, List.of(StreamFilter.parse(filter)), null, 50, from, to, read);
            default -> sql.events(src, StreamQuery.of(null, "fixture:" + src.entity().id(), null, null, null,
                    new String[] {filter}, null, from, to), null, 2001, null, List.of(), true, read);
        };
        SqlQuery l2Sql = build.apply(new StreamSql().withArmPredicates(IndexArmPredicates.IX_STAMP), ix);
        try (Connection conn = runner.connect(l2)) {
            ResultCheck.Fingerprint withIxStamp = execute(conn, BenchQuery.of(l2Sql));
            ResultCheck.Fingerprint withMetadata = execute(conn, BenchQuery.of(build.apply(
                    new StreamSql().withArmPredicates(IndexArmPredicates.METADATA), ix)));
            ResultCheck.Fingerprint decoded = execute(conn, BenchQuery.of(build.apply(new StreamSql(), IndexRead.NONE)));
            assertThat(withIxStamp.rows()).isPositive();
            assertThat(withIxStamp).isEqualTo(withMetadata).isEqualTo(decoded);
        }
        assertThat(l2Sql.sql()).as("arms on the entity table").contains(" UNION ALL ").doesNotContain("ix_stamp IN");
    }

    @Test
    void l2ArmsOnTheGeneralTableReadIxStamp() throws Exception {
        BenchCase c = c(Layout.L2, QueryKind.DENSITY, FilterKind.ONLY_STRING, Frequency.MEDIUM, Window.H6);
        SqlQuery sql = FACTORY.build(c, LAKES.get(Layout.L2), values(Frequency.MEDIUM, Window.H6)).resolve(null);
        assertThat(sql.sql()).contains("(g.ix_stamp IN (").contains(" AND (g.ix_stamp NOT IN (")
                .doesNotContain("metadata.skipped IS NULL");
    }

    /** Controller fix 1: L2 statements whose arms are METADATA's (L1 under the L2 label) are refused, not measured. */
    @Test
    void anL2StatementWithMetadataArmsIsRefused() {
        BuiltLake l2 = LAKES.get(Layout.L2);
        QueryFactory.Fields fields = QueryFactory.Fields.of(l2.plan());
        StreamDimension dim = fields.stringDim();
        IndexRead ix = new IndexRead(l2.stamps(), Map.of(dim, IndexRead.fieldMember(fields.stringField().name())),
                List.of(), false, false);
        ResolvedSource src = ResolvedSource.ofTopics(List.of(l2.topic()), Map.of(l2.topic(), false));
        Instant from = Window.H6.from(l2.newest());
        Instant to = Window.H6.to(l2.newest());
        SqlQuery l1Arms = new StreamSql().withArmPredicates(IndexArmPredicates.METADATA)
                .values(src, dim, List.of(), null, 50, from, to, ix);
        SqlQuery l2Arms = new StreamSql().withArmPredicates(IndexArmPredicates.IX_STAMP).values(src, dim, List.of(), null, 50,
                from, to, ix);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> QueryFactory.checkIxStampArms(l1Arms, ix))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("ix_stamp");
        assertThat(QueryFactory.checkIxStampArms(l2Arms, ix)).isSameAs(l2Arms);
        assertThat(QueryFactory.checkIxStampArms(l1Arms, IndexRead.NONE)).as("no active read, no arms").isSameAs(l1Arms);
    }

    /**
     * Controller fix 2: the footer bytes {@link IoCapture} counts per file equal what the catalog says the file's footer
     * is ({@code ducklake_data_file.footer_size}), for every file a cold statement opened, on each lake.
     */
    @ParameterizedTest
    @EnumSource(value = Layout.class, names = {"L0", "L1", "L2"})
    void footerBytesPerFileMatchTheCatalogsFooterSizes(Layout layout) throws Exception {
        BuiltLake lake = LAKES.get(layout);
        Map<String, long[]> catalog = new LinkedHashMap<>();   // file name → [footer_size, file_size_bytes]
        int checked = 0;
        for (BenchCase c : List.of(c(layout, QueryKind.EVENTS_FIRST, FilterKind.NONE, null, Window.H6),
                c(layout, QueryKind.VALUES, FilterKind.ONLY_ENTITY, Frequency.RARE, Window.H6),
                c(layout, QueryKind.DENSITY, FilterKind.ONLY_STRING, Frequency.MEDIUM, Window.M15))) {
            try (Connection conn = runner.connect(lake); Statement st = conn.createStatement()) {
                if (catalog.isEmpty()) {
                    try (ResultSet rs = st.executeQuery("SELECT path, footer_size, file_size_bytes"
                            + " FROM __ducklake_metadata_lake.ducklake_data_file")) {
                        while (rs.next()) {
                            String path = rs.getString(1);
                            catalog.put(path.substring(path.lastIndexOf('/') + 1), new long[] {rs.getLong(2), rs.getLong(3)});
                        }
                    }
                }
                st.execute("SET enable_external_file_cache = false");
                st.execute(IoCapture.CLEAR);
                execute(conn, FACTORY.build(c, lake, values(c.frequency(), c.window())));
                IoCapture.Capture cap = IoCapture.capture(conn);
                assertThat(cap.footerBytesByFile()).as("%s %s", layout, c.kind()).isNotEmpty();
                for (Map.Entry<String, Long> e : cap.footerBytesByFile().entrySet()) {
                    String name = e.getKey().substring(e.getKey().lastIndexOf('/') + 1);
                    long[] meta = catalog.get(name);
                    assertThat(meta).as("catalog row of %s", name).isNotNull();
                    System.out.printf("[footer] %s %s %s: counted %d, catalog footer_size %d (file %d bytes)%n", layout,
                            c.kind(), name, e.getValue(), meta[0], meta[1]);
                    assertThat(e.getValue()).as("footer bytes of %s", name).isEqualTo(meta[0] + 8);
                    checked++;
                }
                assertThat(cap.footerBytesByFile().keySet()).as("every file read has its footer counted")
                        .containsAll(cap.dataReads().keySet());
            }
        }
        assertThat(checked).isPositive();
    }

    static ResultCheck.Fingerprint execute(Connection conn, BenchQuery q) throws Exception {
        SqlQuery sql = q.resolve(conn);
        try (PreparedStatement ps = conn.prepareStatement(sql.sql())) {
            sql.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return ResultCheck.of(rs);
            }
        }
    }

    /** Minute-aligned density bounds for the hand-built entity statements. */
    static final class StreamSqlTimes {
        static Instant floor(Instant t) {
            return com.joxette.timeline.StreamService.floor(t, 60);
        }

        static Instant ceil(Instant t) {
            return com.joxette.timeline.StreamService.ceil(t, 60);
        }
    }
}
