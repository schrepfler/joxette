package com.joxette.bench;

import com.joxette.bench.data.FixtureIndex;
import com.joxette.bench.data.SeedReader;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.data.Tier;
import com.joxette.bench.lake.BenchRouting;
import com.joxette.bench.lake.BloomProbe;
import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.lake.LakeBuilder;
import com.joxette.bench.lake.Layout;
import com.joxette.bench.query.BenchCase;
import com.joxette.bench.query.BenchCase.FilterKind;
import com.joxette.bench.query.BenchCase.Frequency;
import com.joxette.bench.query.BenchCase.QueryKind;
import com.joxette.bench.query.BenchCase.Window;
import com.joxette.bench.query.BenchQuery;
import com.joxette.bench.query.CaseRunner;
import com.joxette.bench.query.CaseRunner.CaseResult;
import com.joxette.bench.query.QueryFactory;
import com.joxette.bench.query.ValuePicker;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.timeline.StreamCursor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.fail;

/**
 * The index read-cost benchmark (spec 6–8): builds each dataset's lakes, measures every case cold and warm under each
 * latency profile, and writes {@code results.csv}, {@code environment.json} and the report.
 *
 * <ul>
 *   <li><b>Datasets:</b> R (the real seed, {@code -Dbench.seed}) first, then the synthetic tiers up to {@code -Dbench.tier}
 *       (S2 runs S1 first, S3 runs S1 and S2 first); {@code smoke} mode: S0 only. Before building a dataset its storage is
 *       estimated ({@link DiskBudget}); if free disk is short the run stops there, writes what it has, and fails.</li>
 *   <li><b>Lakes:</b> L3 (serves L0 and L3) and L1, production's writer with the index on (serves L1, L2 and L2P;
 *       also L0 when no L3 lake is built). {@code routing} modes build the L1 lake only. Measured fresh, then compacted
 *       in place and measured again. A dataset's buckets and work directory are deleted before the next dataset is built.</li>
 *   <li><b>Values and cursors</b> are picked once per dataset on the fresh L0 data and shared by every layout and state,
 *       so every answer is checked against the same L0 reference.</li>
 *   <li><b>Order:</b> per (dataset, state, profile) every L0 case runs before the other layouts' cases, so L0's
 *       reference answers exist; each case runs cold, then warm.</li>
 *   <li><b>L4:</b> {@link BloomProbe} runs once; its outcome and evidence go to {@code environment.json}; L4 cases are
 *       recorded {@code skipped:not supported} (or {@code skipped:not built} if the probe ever finds skipping works).</li>
 *   <li><b>Privacy:</b> picked filter values never leave memory: the CSV has their share, the environment their shares
 *       and skip reasons, the report neither. Real data and its lakes stay under {@code target/bench-data/}.</li>
 * </ul>
 *
 * Run: {@code mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmark -Dbench.tier=S1 -Dbench.profiles=P0}
 * (see {@code docs/benchmarks/README.md}). Modes ({@code -Dbench.mode}): {@code full} (default), {@code smoke},
 * {@code routing} (production's routing against the pre-change one, on the production writer's lake; see
 * {@link Matrix#of}) and {@code routing-gate} (the part of {@code routing} that decides the read switch; H6 only,
 * without D7's minute-long event pages) and {@code routing-events} (its event pages, L0 against L2). Only {@code full} writes the report under {@code docs/benchmarks/}; the others stay under {@code target/}.
 */
@Tag("benchmark")
public class IndexReadBenchmark {

    static final Instant SYNTHETIC_END = Instant.parse("2026-12-01T00:00:00Z");
    static final long SYNTHETIC_SEED = 42L;
    /** The lakes built per dataset (full and smoke): L3 serves L0 too, L1 serves L2 and L2P. */
    static final List<Layout> BUILT = List.of(Layout.L3, Layout.L1);
    static final List<String> STATES = List.of("fresh", "compacted");
    static final List<String> PHASES = List.of(CaseRunner.COLD, CaseRunner.WARM);
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void run() throws Exception {
        Summary s = run(BenchConfig.fromSystemProperties());
        if (s.aborted().isPresent()) fail(s.aborted().get());
    }

    /**
     * @param pickedValues the filter values the run used (in memory only, for the no-values check)
     * @param bucketBytes  bytes per lake bucket and state
     * @param aborted      why the run stopped before its last dataset (disk), if it did
     */
    public record Summary(Path csv, Path environment, Path report, int rows, Set<String> pickedValues, Duration duration,
                          Map<String, Long> bucketBytes, Optional<String> aborted) {}

    /**
     * The measured cases: layouts × kinds × filters × windows (per dataset, state and profile) that {@code include}
     * keeps, read from the {@code built} lakes (in that order: the first lake serving a layout is its lake).
     */
    record Matrix(List<Layout> built, List<Layout> layouts, List<QueryKind> kinds, List<FilterSpec> filters,
                  List<Window> windows, java.util.function.Predicate<BenchCase> include) {

        Matrix(List<Layout> built, List<Layout> layouts, List<QueryKind> kinds, List<FilterSpec> filters,
               List<Window> windows) {
            this(built, layouts, kinds, filters, windows, c -> true);
        }

        /**
         * {@code routing}: the L1 lake only (production's writer, index on), read as L0 (reads off), L1 (pre-change arms
         * and routing) and L2 (production's {@code StreamSql} and resolver); every kind; no filter and the rare entity,
         * string-only and string-hide filters; H6 and D7. {@code routing-gate}: H6 only, L1 for entity-filtered density
         * only (the entity routing comparison), everything else for L0 and L2. {@code routing-events}: routing-gate's
         * events pages only, L0 and L2.
         */
        static Matrix of(String mode) {
            List<QueryKind> kinds = List.of(QueryKind.values());
            if (mode.equals("smoke")) {
                return new Matrix(BUILT, List.of(Layout.L0, Layout.L1, Layout.L2, Layout.L3), kinds,
                        List.of(new FilterSpec(FilterKind.NONE, null), new FilterSpec(FilterKind.ONLY_ENTITY, Frequency.RARE)),
                        List.of(Window.H6));
            }
            if (mode.equals("routing") || mode.equals("routing-gate") || mode.equals("routing-events")) {
                List<FilterSpec> filters = List.of(new FilterSpec(FilterKind.NONE, null),
                        new FilterSpec(FilterKind.ONLY_ENTITY, Frequency.RARE),
                        new FilterSpec(FilterKind.ONLY_STRING, Frequency.RARE),
                        new FilterSpec(FilterKind.HIDE_STRING, Frequency.RARE));
                List<Layout> layouts = List.of(Layout.L0, Layout.L1, Layout.L2);
                if (mode.equals("routing")) {
                    return new Matrix(List.of(Layout.L1), layouts, kinds, filters, List.of(Window.H6, Window.D7));
                }
                if (mode.equals("routing-events")) {
                    return new Matrix(List.of(Layout.L1), List.of(Layout.L0, Layout.L2),
                            List.of(QueryKind.EVENTS_FIRST, QueryKind.EVENTS_NEXT), filters, List.of(Window.H6));
                }
                return new Matrix(List.of(Layout.L1), layouts, kinds, filters, List.of(Window.H6),
                        c -> c.layout() != Layout.L1 || (c.kind() == QueryKind.DENSITY && c.filter() == FilterKind.ONLY_ENTITY));
            }
            if (!mode.equals("full")) throw new IllegalArgumentException("unknown bench.mode " + mode);
            List<FilterSpec> filters = new ArrayList<>();
            filters.add(new FilterSpec(FilterKind.NONE, null));
            for (FilterKind f : List.of(FilterKind.ONLY_ENTITY, FilterKind.ONLY_STRING, FilterKind.ONLY_LONG,
                    FilterKind.HIDE_STRING)) {
                for (Frequency fr : Frequency.values()) filters.add(new FilterSpec(f, fr));
            }
            return new Matrix(BUILT, List.of(Layout.L0, Layout.L1, Layout.L2, Layout.L2P, Layout.L3, Layout.L4), kinds,
                    filters, List.of(Window.values()));
        }

        /** The included cases of one (dataset, state, profile), in run order (L0 first). */
        List<BenchCase> cases(String dataset, String state, LatencyProfile p) {
            List<BenchCase> out = new ArrayList<>();
            for (Layout layout : layouts) {
                for (QueryKind kind : kinds) {
                    for (FilterSpec f : filters) {
                        for (Window w : windows) {
                            BenchCase c = new BenchCase(layout, dataset, state, p, kind, f.kind(), f.frequency(), w);
                            if (include.test(c)) out.add(c);
                        }
                    }
                }
            }
            return out;
        }

        int casesPerProfile() {
            return cases("-", "fresh", null).size();
        }

        /** The lake {@code layout}'s cases read: the first built lake serving it (null for L4, never built). */
        BuiltLake lakeFor(Map<Layout, BuiltLake> lakes, Layout layout) {
            for (Layout l : built) {
                BuiltLake lake = lakes.get(l);
                if (lake != null && lake.serves(layout)) return lake;
            }
            return null;
        }
    }

    record FilterSpec(FilterKind kind, Frequency frequency) {}

    record Dataset(String name, long messages, Supplier<Stream<ConsumerRecord<String, byte[]>>> records, Path workDir,
                   boolean real) {}

    /** Per dataset: the picked value selection per (value kind, frequency, window) and the next-page cursors. */
    static final class Setup {
        final Map<String, ValuePicker.Selection> selections = new HashMap<>();
        final Map<String, Optional<StreamCursor>> cursors = new HashMap<>();

        static String key(FilterKind k, Frequency f, Window w) {
            return k + "|" + f + "|" + w;
        }
    }

    // ---- the run ----

    public static Summary run(BenchConfig cfg) throws Exception {
        long t0 = System.nanoTime();
        Instant started = Instant.now();
        String runId = cfg.resultsDir().getFileName().toString();
        Matrix matrix = Matrix.of(cfg.mode());
        Path csv = cfg.resultsDir().resolve("results.csv");
        Path envFile = cfg.resultsDir().resolve("environment.json");
        Path report = cfg.resultsDir().resolve("report.md");
        Set<String> picked = new LinkedHashSet<>();
        Map<String, Long> bucketBytes = new LinkedHashMap<>();
        ObjectNode env = environment(cfg, runId, started);
        ArrayNode datasetsJson = env.putArray("datasets");
        String aborted = null;
        int rows = 0;
        Files.createDirectories(cfg.resultsDir());
        try (BenchStore store = BenchStore.start(); ResultsWriter out = new ResultsWriter(csv, runId)) {
            BloomProbe.Outcome bloom = BloomProbe.run(store);
            ObjectNode b = env.putObject("bloomProbe");
            b.put("written", bloom.written());
            b.put("usedForSkipping", bloom.usedForSkipping());
            b.put("evidence", bloom.evidence());
            log("bloom probe: written=" + bloom.written() + " usedForSkipping=" + bloom.usedForSkipping());
            OptionalDouble bytesPerMessage = OptionalDouble.empty();
            for (Dataset d : datasets(cfg, runId)) {
                Files.createDirectories(d.workDir());
                long free = Math.min(store.storeFreeBytes(), Files.getFileStore(d.workDir()).getUsableSpace());
                DiskBudget.Check check = DiskBudget.check(d.name(),
                        DiskBudget.required(d.name(), DiskBudget.estimate(d.messages(), bytesPerMessage)), free);
                log(check.message());
                if (!check.fits()) {
                    aborted = check.message();
                    deleteTree(d.workDir());
                    break;
                }
                ObjectNode dj = datasetsJson.addObject();
                double perMessage = runDataset(store, cfg, matrix, d, out, bloom, picked, bucketBytes, dj, t0);
                bytesPerMessage = OptionalDouble.of(perMessage);
            }
            rows = out.rows();
        } finally {
            long seconds = Duration.ofNanos(System.nanoTime() - t0).toSeconds();
            env.put("durationSeconds", seconds);
            env.put("aborted", aborted);
            ObjectNode bb = env.putObject("bucketBytes");
            bucketBytes.forEach(bb::put);
            JSON.writerWithDefaultPrettyPrinter().writeValue(envFile.toFile(), env);
            if (Files.exists(csv)) {
                ReportWriter.write(csv, report);
                if (cfg.mode().equals("full")) {
                    Path docs = repoRoot().resolve("docs").resolve("benchmarks")
                            .resolve(LocalDate.now() + "-index-read-cost.md");
                    ReportWriter.write(csv, docs);
                    log("report: " + docs.toAbsolutePath());
                }
            }
            log("duration " + seconds + " s; results " + cfg.resultsDir().toAbsolutePath());
            bucketBytes.forEach((k, v) -> log("bucket " + k + ": " + DiskBudget.gb(v)));
            if (aborted != null) log("ABORTED: " + aborted);
        }
        return new Summary(csv, envFile, report, rows, picked, Duration.ofNanos(System.nanoTime() - t0), bucketBytes,
                Optional.ofNullable(aborted));
    }

    /** Builds, measures and deletes one dataset's lakes; returns its measured bytes per message per lake. */
    private static double runDataset(BenchStore store, BenchConfig cfg, Matrix m, Dataset d, ResultsWriter out,
                                     BloomProbe.Outcome bloom, Set<String> picked, Map<String, Long> bucketBytes,
                                     ObjectNode dj, long t0) throws Exception {
        long started = System.nanoTime();
        dj.put("name", d.name());
        dj.put("real", d.real());
        dj.put("messages", d.messages());
        if (!d.real()) {
            dj.put("generatorSeed", SYNTHETIC_SEED);
            dj.put("generatorEnd", SYNTHETIC_END.toString());
        }
        ArrayNode lakesJson = dj.putArray("lakes");
        LakeBuilder builder = new LakeBuilder(store, d.workDir(), LakeBuilder.committedProfile());
        Map<Layout, BuiltLake> lakes = new EnumMap<>(Layout.class);
        Map<Layout, Long> biggest = new EnumMap<>(Layout.class);
        try {
            for (Layout l : m.built()) {
                long b0 = System.nanoTime();
                BuiltLake lake = builder.build(l, d.name(), d.records());
                lakes.put(l, lake);
                biggest.merge(l, sizes(store, lake, lakesJson, bucketBytes, (System.nanoTime() - b0) / 1e9), Math::max);
            }
            dj.put("newest", m.lakeFor(lakes, Layout.L0).newest().toString());
            dj.put("stamps", lakes.get(Layout.L1).stamps().size());
            try (CaseRunner runner = new CaseRunner(store)) {
                store.apply(LatencyProfile.P0);
                Setup setup = setup(runner, m.lakeFor(lakes, Layout.L0), m, picked, dj);
                int total = m.casesPerProfile() * cfg.profiles().size() * STATES.size();
                int[] done = {0};
                for (String state : STATES) {
                    if (state.equals("compacted")) {
                        for (Layout l : m.built()) {
                            long c0 = System.nanoTime();
                            BuiltLake compacted = builder.compactInPlace(lakes.get(l));
                            lakes.put(l, compacted);
                            biggest.merge(l, sizes(store, compacted, lakesJson, bucketBytes, (System.nanoTime() - c0) / 1e9),
                                    Math::max);
                        }
                    }
                    for (LatencyProfile p : cfg.profiles()) {
                        store.apply(p);
                        for (BenchCase c : m.cases(d.name(), state, p)) {   // L0 first: its answers are the references
                            runCase(runner, out, c, m.lakeFor(lakes, c.layout()), setup, bloom);
                            done[0]++;
                            if (done[0] % 20 == 0 || done[0] == total) {
                                log(String.format(Locale.ROOT, "%s: %d/%d cases, %d s elapsed", d.name(), done[0],
                                        total, Duration.ofNanos(System.nanoTime() - t0).toSeconds()));
                            }
                        }
                    }
                }
            }
        } finally {
            for (Layout l : m.built()) {
                try {
                    store.deleteBucket(LakeBuilder.lakeName(d.name(), l, "fresh"));
                } catch (RuntimeException e) {
                    log("could not delete the bucket of " + d.name() + " " + l + ": " + e.getMessage());
                }
            }
            deleteTree(d.workDir());
            dj.put("durationSeconds", Duration.ofNanos(System.nanoTime() - started).toSeconds());
        }
        long perLake = biggest.values().stream().mapToLong(Long::longValue).sum() / Math.max(1, biggest.size());
        return perLake / (double) d.messages();
    }

    /** Picks every filter value and next-page cursor the matrix needs, on the fresh L0 data; records shares only. */
    private static Setup setup(CaseRunner runner, BuiltLake l0, Matrix m, Set<String> picked, ObjectNode dj)
            throws SQLException {
        Setup s = new Setup();
        ValuePicker picker = new ValuePicker();
        QueryFactory factory = new QueryFactory();
        ArrayNode picks = dj.putArray("picks");
        try (Connection conn = runner.connect(l0)) {
            fieldStats(conn, l0, dj);
            for (FilterSpec f : m.filters()) {
                for (Window w : m.windows()) {
                    Map<FilterKind, String> values = Map.of();
                    if (f.kind() != FilterKind.NONE) {
                        FilterKind vk = f.kind().valueKind();
                        String key = Setup.key(vk, f.frequency(), w);
                        ValuePicker.Selection sel = s.selections.get(key);
                        if (sel == null) {
                            sel = picker.select(conn, l0, vk, f.frequency(), w);
                            s.selections.put(key, sel);
                            ObjectNode pj = picks.addObject();
                            pj.put("filter", vk.name());
                            pj.put("frequency", f.frequency().name());
                            pj.put("window", w.name());
                            pj.put("target", f.frequency().share());
                            if (sel.within()) pj.put("share", sel.closest().share());
                            else pj.put("skipped", sel.skipReason());
                        }
                        if (!sel.within()) continue;
                        picked.add(sel.closest().value());
                        values = Map.of(vk, sel.closest().value());
                    }
                    BenchCase c = new BenchCase(Layout.L0, l0.dataset(), l0.state(), null, QueryKind.EVENTS_FIRST, f.kind(),
                            f.frequency(), w);
                    if (m.kinds().contains(QueryKind.EVENTS_NEXT)) {
                        s.cursors.put(Setup.key(f.kind(), f.frequency(), w), factory.cursorAfterFirstPage(conn, c, l0, values));
                    }
                }
            }
        }
        return s;
    }

    private static void runCase(CaseRunner runner, ResultsWriter out, BenchCase c, BuiltLake lake, Setup setup,
                                BloomProbe.Outcome bloom) {
        if (c.layout() == Layout.L4) {
            skip(out, c, bloom.usedForSkipping() ? "not built" : "not supported", null);
            return;
        }
        Double share = null;
        Map<FilterKind, String> values = Map.of();
        if (c.filter() != FilterKind.NONE) {
            ValuePicker.Selection sel = setup.selections.get(Setup.key(c.filter().valueKind(), c.frequency(), c.window()));
            if (!sel.within()) {
                skip(out, c, sel.skipReason(), null);
                return;
            }
            share = sel.closest().share();
            values = Map.of(c.filter().valueKind(), sel.closest().value());
        }
        StreamCursor after = null;
        if (c.kind() == QueryKind.EVENTS_NEXT) {
            Optional<StreamCursor> cursor = setup.cursors.get(Setup.key(c.filter(), c.frequency(), c.window()));
            if (cursor == null || cursor.isEmpty()) {
                skip(out, c, "no second page", share);
                return;
            }
            after = cursor.get();
        }
        int written = 0;
        try {
            BenchQuery q = new QueryFactory().build(c, lake, values, after);
            CaseResult cold = runner.cold(c, lake, q);
            out.write(cold, share);
            written++;
            print(cold);
            CaseResult warm = runner.warm(c, lake, q);
            out.write(warm, share);
            written++;
            print(warm);
        } catch (SQLException | RuntimeException e) {
            // the message can quote SQL or data: it goes to the console only, the CSV gets the exception's class
            System.err.println("[bench] " + c + " failed: " + e);
            for (String phase : PHASES.subList(written, PHASES.size())) {
                out.write(new CaseResult(c, phase, null, null, null, "error:" + e.getClass().getSimpleName(), List.of()),
                        share);
            }
        }
    }

    private static void skip(ResultsWriter out, BenchCase c, String reason, Double share) {
        for (String phase : PHASES) out.write(CaseResult.skipped(c, phase, reason), share);
    }

    private static void print(CaseResult r) {
        BenchCase c = r.c();
        System.out.printf(Locale.ROOT, "[bench] %s %s %s %s %s %s %s %s %s: %.1f ms (%d runs) %s%n", c.dataset(), c.state(),
                c.profile(), c.layout(), c.kind(), c.filter(), c.frequency() == null ? "-" : c.frequency(), c.window(),
                r.phase(), r.time().median(), r.samplesMs().size(), r.status());
    }

    /** Records the lake's bucket and catalog sizes; returns their sum. */
    private static long sizes(BenchStore store, BuiltLake lake, ArrayNode lakesJson, Map<String, Long> bucketBytes,
                              double seconds) throws IOException {
        long bucket = store.bucketBytes(lake.bucket());
        long catalog = Files.size(lake.catalogFile()) + (Files.exists(lake.configFile()) ? Files.size(lake.configFile()) : 0);
        ObjectNode lj = lakesJson.addObject();
        lj.put("layout", lake.layout().name());
        lj.put("serves", String.join(", ", lake.served().stream().map(Layout::name).toList()));
        lj.put("state", lake.state());
        lj.put("bucket", lake.bucket());
        lj.put("bucketBytes", bucket);
        lj.put("catalogBytes", catalog);
        lj.put(lake.state().equals("fresh") ? "buildSeconds" : "compactSeconds", Math.round(seconds));
        bucketBytes.put(lake.bucket() + " (" + lake.state() + ")", bucket);
        log(String.format(Locale.ROOT, "%s %s %s: bucket %s, catalog %s, %.0f s", lake.dataset(), lake.layout(), lake.state(),
                DiskBudget.gb(bucket), DiskBudget.gb(catalog), seconds));
        return bucket + catalog;
    }

    /** Rows and measured cardinalities of the indexed fields and the entity over the whole dataset (no values). */
    private static void fieldStats(Connection conn, BuiltLake l0, ObjectNode dj) throws SQLException {
        FixtureIndex fx = FixtureIndex.load();
        ArrayNode fields = dj.putArray("fields");
        String general = "lake.main." + l0.generalTable();
        try (Statement st = conn.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT count(*) FROM " + general)) {
                rs.next();
                dj.put("rows", rs.getLong(1));
            }
            try (ResultSet rs = st.executeQuery("SELECT count(DISTINCT entity_id) FROM lake.main.entity_" + fx.entityType())) {
                rs.next();
                dj.put("entities", rs.getLong(1));
            }
        }
        Map<String, Integer> profileDistinct = new HashMap<>();
        for (FixtureIndex.IndexedField f : fx.indexedFields()) profileDistinct.put(f.name(), f.distinctPerDay());
        for (IndexedFieldConfig f : fx.indexedFieldConfigs()) {
            try (PreparedStatement ps = conn.prepareStatement("SELECT count(DISTINCT v), count(v) FROM (SELECT"
                    + " TRY(json_extract_string(TRY(decode(kafka_value)), ?)) AS v FROM " + general + ")")) {
                ps.setString(1, f.expression());
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    ObjectNode fj = fields.addObject();
                    fj.put("name", f.name());
                    fj.put("type", f.type() == IndexedFieldType.LONG ? "long" : "string");
                    fj.put("path", f.expression());
                    fj.put("distinct", rs.getLong(1));
                    fj.put("present", rs.getLong(2));
                    Integer seed = profileDistinct.get(f.name());
                    if (seed != null) fj.put("seedDistinctPerDay", seed);
                }
            }
        }
    }

    // ---- datasets ----

    static List<Dataset> datasets(BenchConfig cfg, String runId) {
        List<Dataset> out = new ArrayList<>();
        if (cfg.mode().equals("smoke")) {
            out.add(synthetic(Tier.S0, runId));
            return out;
        }
        cfg.seed().ifPresent(seed -> {
            long n;
            try (Stream<ConsumerRecord<String, byte[]>> s = SeedReader.records(seed)) {
                n = s.count();
            }
            out.add(new Dataset("R", n, () -> SeedReader.records(seed),
                    Path.of("target", "bench-data", "lakes-" + runId), true));
        });
        Tier last = Tier.valueOf(cfg.tier());
        for (Tier t : Tier.values()) {
            if (t == Tier.S0 && last != Tier.S0) continue;
            out.add(synthetic(t, runId));
            if (t == last) break;
        }
        return out;
    }

    private static Dataset synthetic(Tier t, String runId) {
        SyntheticGenerator gen = new SyntheticGenerator(LakeBuilder.committedProfile(), SYNTHETIC_SEED, SYNTHETIC_END);
        return new Dataset(t.name(), t.messages(), () -> gen.generate(t),
                Path.of("target", "bench-lakes", runId + "-" + t.name()), false);
    }

    // ---- environment ----

    private static ObjectNode environment(BenchConfig cfg, String runId, Instant started) throws SQLException {
        ObjectNode env = JSON.createObjectNode();
        env.put("runId", runId);
        env.put("mode", cfg.mode());
        env.put("tier", cfg.mode().equals("smoke") ? "S0" : cfg.tier());
        env.put("seedGiven", cfg.seed().isPresent());
        env.put("startedAt", started.toString());
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement st = c.createStatement()) {
            for (String ext : List.of("ducklake", "httpfs")) {
                st.execute("INSTALL " + ext);
                st.execute("LOAD " + ext);
            }
            try (ResultSet rs = st.executeQuery("SELECT version()")) {
                rs.next();
                env.put("duckdbVersion", rs.getString(1));
            }
            try (ResultSet rs = st.executeQuery("SELECT extension_name, extension_version FROM duckdb_extensions()"
                    + " WHERE extension_name IN ('ducklake', 'httpfs')")) {
                while (rs.next()) env.put(rs.getString(1) + "Version", rs.getString(2));
            }
        }
        env.put("jvm", System.getProperty("java.vm.name") + " " + System.getProperty("java.runtime.version"));
        env.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version") + " " + System.getProperty("os.arch"));
        env.put("cpu", cpu() + ", " + Runtime.getRuntime().availableProcessors() + " processors");
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
            env.put("memoryBytes", os.getTotalMemorySize());
        }
        env.put("maxHeapBytes", Runtime.getRuntime().maxMemory());
        env.put("gitCommit", gitCommit());
        ArrayNode profiles = env.putArray("profiles");
        for (LatencyProfile p : cfg.profiles()) {
            ObjectNode pj = profiles.addObject();
            pj.put("name", p.name());
            pj.put("direction", "downstream");
            pj.put("latencyMs", p.latencyMs());
            pj.put("jitterMs", p.jitterMs());
            if (p.bandwidthKbps() != null) pj.put("bandwidthKBps", p.bandwidthKbps());
        }
        ObjectNode lake = env.putObject("lakeSettings");
        lake.put("dataInliningRowLimit", LakeBuilder.INLINING_ROW_LIMIT);
        lake.put("writeBatchSize", LakeBuilder.BATCH_SIZE);
        lake.put("entityBuckets", BenchRouting.ENTITY_BUCKETS);
        lake.put("rowGroupAndTargetFileSize", "DuckLake defaults");
        lake.put("compaction", "production ducklake_merge_adjacent_files, in place; snapshot expiry and cleanup");
        FixtureIndex fx = FixtureIndex.load();
        ObjectNode index = env.putObject("indexPlan");
        index.put("topic", fx.topic());
        index.put("entityType", fx.entityType());
        index.put("matchers", fx.matchers().size());
        ArrayNode fields = index.putArray("fields");
        for (FixtureIndex.IndexedField f : fx.indexedFields()) {
            ObjectNode fj = fields.addObject();
            fj.put("name", f.name());
            fj.put("type", f.type());
            fj.put("path", f.expression());
            if (f.distinctPerDay() != null) fj.put("seedDistinctPerDay", f.distinctPerDay());
        }
        return env;
    }

    private static String cpu() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        try {
            if (os.contains("mac")) return command("sysctl", "-n", "machdep.cpu.brand_string");
            Path info = Path.of("/proc/cpuinfo");
            if (Files.exists(info)) {
                try (Stream<String> lines = Files.lines(info)) {
                    return lines.filter(l -> l.startsWith("model name")).map(l -> l.substring(l.indexOf(':') + 1).trim())
                            .findFirst().orElse(System.getProperty("os.arch"));
                }
            }
        } catch (IOException | RuntimeException e) {
            // fall through
        }
        return System.getProperty("os.arch");
    }

    private static String gitCommit() {
        try {
            String head = command("git", "rev-parse", "HEAD");
            boolean dirty = !command("git", "status", "--porcelain", "--untracked-files=no").isBlank();
            return head + (dirty ? " (uncommitted changes)" : "");
        } catch (RuntimeException e) {
            return "unknown";
        }
    }

    private static String command(String... cmd) {
        try {
            Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
            if (p.waitFor() != 0) throw new IllegalStateException(String.join(" ", cmd) + ": " + out);
            return out;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // ---- files ----

    /** The repository root (the directory with {@code .git} at or above the working directory). */
    static Path repoRoot() {
        Path dir = Path.of("").toAbsolutePath();
        for (Path p = dir; p != null; p = p.getParent()) {
            if (Files.exists(p.resolve(".git"))) return p;
        }
        return dir;
    }

    static void deleteTree(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
        }
    }

    private static void log(String s) {
        System.out.println("[bench] " + s);
    }
}
