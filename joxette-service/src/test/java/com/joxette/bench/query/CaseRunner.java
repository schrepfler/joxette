package com.joxette.bench.query;

import com.joxette.bench.BenchStore;
import com.joxette.bench.LatencyProfile;
import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.lake.Layout;
import com.joxette.timeline.SqlQuery;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs a case cold and warm (spec 6.5, 7.4) and checks its answer against L0's (spec 4).
 *
 * <ul>
 *   <li><b>Reading.</b> Every run reads a plain copy of the lake's catalog file (one per lake and state, made on first use,
 *       next to the catalog, attached {@code READ_ONLY} so it never changes), from a new in-memory DuckDB with a fresh S3
 *       secret for the store's proxied endpoint.</li>
 *   <li><b>Cold</b>: a new instance per run, {@code enable_external_file_cache=false}, one execution.</li>
 *   <li><b>Warm</b>: one instance, one warm-up, then runs until {@link NoiseRule} is stable (at least
 *       {@value NoiseRule#MIN_RUNS}) or {@value NoiseRule#MAX_RUNS} runs.</li>
 *   <li><b>Measured</b>: resolving the statement (L3: its lookup read), executing it and reading every row out; not the
 *       fingerprint. I/O is the DuckDB log of the same span ({@link IoCapture}): the cold run, the warm phase's last run.
 *       Row groups touched are mapped afterwards ({@link RowGroupMap}, footers read on a separate instance, untimed).</li>
 *   <li><b>L2P</b>: {@code disable_parquet_prefetching=true} under P0, {@code external_file_cache_remote_max_block_size=262144}
 *       under P1/P2 (with the cache off, cold P1/P2 runs read as L2 does).</li>
 *   <li><b>Profile</b>: the store's toxics are set to the case's profile before the run when they differ from the last
 *       profile this runner set.</li>
 *   <li><b>Answer</b>: the first L0 result of a {@link BenchCase#referenceKey()} becomes its reference; every later result
 *       of that key (any layout, state, profile) is compared: {@code ok}, or {@code mismatch:<l0hash>/<hash>} (the
 *       runner goes on; a mismatched warm case stops after its first measured run). A non-L0 case without a reference is
 *       {@code unchecked:no L0 reference}.</li>
 * </ul>
 */
public final class CaseRunner implements AutoCloseable {

    public static final String COLD = "cold";
    public static final String WARM = "warm";
    private static final String STATUS_OK = "ok";

    /**
     * @param time   cold: the one sample (never {@code stable}); warm: the noise rule's outcome
     * @param status {@code ok} | {@code mismatch:<l0hash>/<hash>} | {@code unchecked:no L0 reference} | {@code skipped:<reason>}
     */
    public record CaseResult(BenchCase c, String phase, NoiseRule.Outcome time, IoCapture.Io io,
                             ResultCheck.Fingerprint fp, String status, List<Double> samplesMs) {

        public CaseResult {
            samplesMs = samplesMs == null ? List.of() : List.copyOf(samplesMs);
        }

        public static CaseResult skipped(BenchCase c, String phase, String reason) {
            return new CaseResult(c, phase, null, null, null, "skipped:" + reason, List.of());
        }

        public boolean ok() {
            return status.equals(STATUS_OK);
        }
    }

    private final BenchStore store;
    private final RowGroupMap rowGroups;
    private final Map<String, ResultCheck.Fingerprint> references = new HashMap<>();
    private final Map<String, Path> catalogCopies = new LinkedHashMap<>();
    private final AtomicInteger secrets = new AtomicInteger();
    private LatencyProfile applied;

    public CaseRunner(BenchStore store) {
        this.store = store;
        this.rowGroups = new RowGroupMap(store);
    }

    public CaseResult cold(BenchCase c, BuiltLake lake, SqlQuery q) throws SQLException {
        return cold(c, lake, BenchQuery.of(q));
    }

    public CaseResult warm(BenchCase c, BuiltLake lake, SqlQuery q) throws SQLException {
        return warm(c, lake, BenchQuery.of(q));
    }

    public CaseResult cold(BenchCase c, BuiltLake lake, BenchQuery q) throws SQLException {
        prepare(c, lake);
        try (Connection conn = connect(lake, c, true)) {
            Run run = run(conn, q);
            ResultCheck.Fingerprint fp = run.rows().fingerprint();
            return new CaseResult(c, COLD, NoiseRule.evaluate(List.of(run.ms())), run.io(), fp, check(c, fp),
                    List.of(run.ms()));
        }
    }

    public CaseResult warm(BenchCase c, BuiltLake lake, BenchQuery q) throws SQLException {
        prepare(c, lake);
        try (Connection conn = connect(lake, c, false)) {
            run(conn, q);   // warm-up
            List<Double> samples = new ArrayList<>();
            ResultCheck.Fingerprint fp = null;
            String status = null;
            Run last = null;
            NoiseRule.Outcome outcome = null;
            while (samples.size() < NoiseRule.MAX_RUNS) {
                last = run(conn, q);
                samples.add(last.ms());
                if (fp == null) {
                    fp = last.rows().fingerprint();
                    status = check(c, fp);
                    if (status.startsWith("mismatch:")) break;
                }
                outcome = NoiseRule.evaluate(samples);
                if (outcome.stable()) break;
            }
            if (outcome == null) outcome = NoiseRule.evaluate(samples);
            return new CaseResult(c, WARM, outcome, last.io(), fp, status, samples);
        }
    }

    /**
     * A connection reading {@code lake} as the runs do (in-memory DuckDB, read-only catalog copy, fresh secret), with the
     * external file cache on: setup work such as {@link ValuePicker} and {@link QueryFactory#cursorAfterFirstPage}.
     */
    public Connection connect(BuiltLake lake) throws SQLException {
        return connect(lake, null, false);
    }

    /** Records {@code fp} as the answer every case of {@code c}'s reference key must give. */
    public void reference(BenchCase c, ResultCheck.Fingerprint fp) {
        references.put(c.referenceKey(), fp);
    }

    public Optional<ResultCheck.Fingerprint> reference(BenchCase c) {
        return Optional.ofNullable(references.get(c.referenceKey()));
    }

    /** Deletes the catalog copies this runner made. */
    @Override
    public void close() {
        try {
            rowGroups.close();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        for (Path p : catalogCopies.values()) {
            try {
                Files.deleteIfExists(p);
                Files.deleteIfExists(p.resolveSibling(p.getFileName() + ".wal"));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        catalogCopies.clear();
    }

    // ---- internals ----

    private record Run(double ms, ResultCheck.Rows rows, IoCapture.Io io) {}

    private void prepare(BenchCase c, BuiltLake lake) {
        if (!lake.serves(c.layout())) throw new IllegalArgumentException(lake.layout() + " lake does not serve " + c.layout());
        if (!lake.dataset().equals(c.dataset()) || !lake.state().equals(c.state())) {
            throw new IllegalArgumentException("case " + c.dataset() + "/" + c.state() + " on lake " + lake.dataset() + "/" + lake.state());
        }
        if (c.profile() != null && c.profile() != applied) {
            store.apply(c.profile());
            applied = c.profile();
        }
    }

    private Run run(Connection conn, BenchQuery q) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(IoCapture.CLEAR);
        }
        long t0 = System.nanoTime();
        SqlQuery sql = q.resolve(conn);
        EventAttribution.RowHook hook = q.rowHook();   // production's per-row events attribution, timed
        ResultCheck.Rows rows;
        try (PreparedStatement ps = conn.prepareStatement(sql.sql())) {
            sql.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                rows = ResultCheck.capture(rs, hook);
            }
        }
        double ms = (System.nanoTime() - t0) / 1e6;
        IoCapture.Capture io = IoCapture.capture(conn);
        return new Run(ms, rows, io.io().withRowGroupsTouched(rowGroups.touched(io.dataReads())));
    }

    private String check(BenchCase c, ResultCheck.Fingerprint fp) {
        ResultCheck.Fingerprint ref = references.get(c.referenceKey());
        if (ref == null) {
            if (c.layout() != Layout.L0) return "unchecked:no L0 reference";
            references.put(c.referenceKey(), fp);
            return STATUS_OK;
        }
        return ref.equals(fp) ? STATUS_OK : "mismatch:" + ref.hash() + "/" + fp.hash();
    }

    private Connection connect(BuiltLake lake, BenchCase c, boolean cold) throws SQLException {
        Path copy = catalogCopy(lake);
        Connection conn = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement st = conn.createStatement()) {
            st.execute("LOAD ducklake");
            st.execute("LOAD httpfs");
            if (cold) st.execute("SET enable_external_file_cache = false");
            if (c != null && c.layout() == Layout.L2P) {
                st.execute(c.profile() == LatencyProfile.P0 || c.profile() == null
                        ? "SET disable_parquet_prefetching = true"
                        : "SET external_file_cache_remote_max_block_size = 262144");
            }
            st.execute(store.duckdbSecretSql("bench_read_" + secrets.incrementAndGet()));
            st.execute(IoCapture.ENABLE);
            st.execute(lake.attachSql(copy, true));
        } catch (SQLException | RuntimeException e) {
            conn.close();
            throw e;
        }
        return conn;
    }

    /** A plain copy of the lake's catalog file, one per catalog and state, reused read-only. */
    private synchronized Path catalogCopy(BuiltLake lake) {
        String key = lake.catalogFile() + "|" + lake.state();
        return catalogCopies.computeIfAbsent(key, k -> {
            Path copy = lake.catalogFile().resolveSibling("cold-" + lake.state() + "-" + catalogCopies.size() + ".ducklake");
            try {
                Files.copy(lake.catalogFile(), copy, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return copy;
        });
    }
}
