package com.joxette.bench;

import com.joxette.bench.query.BenchCase;
import com.joxette.bench.query.CaseRunner.CaseResult;
import com.joxette.bench.query.IoCapture;
import com.joxette.bench.query.NoiseRule;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * {@code results.csv}: one row per (case, phase), written and flushed as each result arrives (an aborted run keeps what
 * it measured). A filter's picked value never appears, only its share of the window's rows ({@code value_share});
 * {@code row_groups} is {@link IoCapture.Io#NOT_MEASURED} (-1) when not mapped. Skipped results leave the measurement
 * columns empty; mismatched ones keep their (untrusted) numbers next to their status.
 */
public final class ResultsWriter implements AutoCloseable {

    public static final List<String> COLUMNS = List.of("run_id", "layout", "dataset", "state", "profile", "kind", "filter",
            "frequency", "window", "phase", "median_ms", "lo_ms", "hi_ms", "p90_ms", "runs", "data_bytes", "footer_bytes",
            "catalog_bytes", "read_requests", "files_opened", "row_groups", "http_gets", "http_heads", "rows", "hash",
            "status", "value_share");

    private final BufferedWriter out;
    private final String runId;
    private int rows;

    public ResultsWriter(Path csv, String runId) throws IOException {
        if (csv.getParent() != null) Files.createDirectories(csv.getParent());
        this.out = Files.newBufferedWriter(csv, StandardCharsets.UTF_8);
        this.runId = runId;
        out.write(String.join(",", COLUMNS));
        out.newLine();
        out.flush();
    }

    /**
     * @param valueShare the picked filter value's share of the window's rows; null without a filter or without a value
     */
    public void write(CaseResult r, Double valueShare) {
        try {
            out.write(line(runId, r, valueShare));
            out.newLine();
            out.flush();
            rows++;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public int rows() {
        return rows;
    }

    @Override
    public void close() throws IOException {
        out.close();
    }

    static String line(String runId, CaseResult r, Double valueShare) {
        BenchCase c = r.c();
        NoiseRule.Outcome t = r.time();
        IoCapture.Io io = r.io();
        List<String> f = new ArrayList<>(COLUMNS.size());
        f.add(runId);
        f.add(c.layout().name());
        f.add(c.dataset());
        f.add(c.state());
        f.add(c.profile() == null ? "" : c.profile().name());
        f.add(c.kind().name());
        f.add(c.filter().name());
        f.add(c.frequency() == null ? "" : c.frequency().name());
        f.add(c.window().name());
        f.add(r.phase());
        f.add(t == null ? "" : ms(t.median()));
        f.add(t == null ? "" : ms(t.lo()));
        f.add(t == null ? "" : ms(t.hi()));
        f.add(t == null ? "" : ms(t.p90()));
        f.add(t == null ? "" : Integer.toString(r.samplesMs().size()));
        f.add(io == null ? "" : Long.toString(io.dataBytes()));
        f.add(io == null ? "" : Long.toString(io.footerBytes()));
        f.add(io == null ? "" : Long.toString(io.catalogBytes()));
        f.add(io == null ? "" : Integer.toString(io.readRequests()));
        f.add(io == null ? "" : Integer.toString(io.filesOpened()));
        f.add(io == null ? "" : Integer.toString(io.rowGroupsTouched()));
        f.add(io == null ? "" : Integer.toString(io.httpGets()));
        f.add(io == null ? "" : Integer.toString(io.httpHeads()));
        f.add(r.fp() == null ? "" : Long.toString(r.fp().rows()));
        f.add(r.fp() == null ? "" : r.fp().hash());
        f.add(r.status());
        f.add(valueShare == null ? "" : new java.math.BigDecimal(valueShare)
                .round(new java.math.MathContext(6)).stripTrailingZeros().toPlainString());
        return String.join(",", f.stream().map(ResultsWriter::escape).toList());
    }

    private static String ms(double v) {
        return String.format(Locale.ROOT, "%.3f", v);
    }

    static String escape(String s) {
        if (s.indexOf(',') < 0 && s.indexOf('"') < 0 && s.indexOf('\n') < 0 && s.indexOf('\r') < 0) return s;
        return '"' + s.replace("\"", "\"\"") + '"';
    }

    /** Every row of a {@code results.csv}, as column → text (empty for an empty cell). */
    public static List<Map<String, String>> read(Path csv) {
        String text;
        try {
            text = Files.readString(csv, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        List<List<String>> records = parse(text);
        if (records.isEmpty()) throw new IllegalArgumentException("empty CSV: " + csv);
        List<String> header = records.getFirst();
        List<Map<String, String>> rows = new ArrayList<>();
        for (List<String> rec : records.subList(1, records.size())) {
            if (rec.size() != header.size()) {
                throw new IllegalArgumentException("row of " + rec.size() + " fields, header has " + header.size());
            }
            Map<String, String> row = new LinkedHashMap<>();
            for (int i = 0; i < header.size(); i++) row.put(header.get(i), rec.get(i));
            rows.add(row);
        }
        return rows;
    }

    /** RFC 4180 records (quoted fields may hold commas, quotes and line breaks). */
    private static List<List<String>> parse(String text) {
        List<List<String>> records = new ArrayList<>();
        List<String> rec = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        boolean quoted = false;
        boolean any = false;
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (quoted) {
                if (ch == '"') {
                    if (i + 1 < text.length() && text.charAt(i + 1) == '"') {
                        field.append('"');
                        i++;
                    } else {
                        quoted = false;
                    }
                } else {
                    field.append(ch);
                }
                continue;
            }
            switch (ch) {
                case '"' -> {
                    quoted = true;
                    any = true;
                }
                case ',' -> {
                    rec.add(field.toString());
                    field.setLength(0);
                    any = true;
                }
                case '\r' -> { }
                case '\n' -> {
                    rec.add(field.toString());
                    field.setLength(0);
                    records.add(rec);
                    rec = new ArrayList<>();
                    any = false;
                }
                default -> {
                    field.append(ch);
                    any = true;
                }
            }
        }
        if (any || field.length() > 0) {
            rec.add(field.toString());
            records.add(rec);
        }
        return records;
    }
}
