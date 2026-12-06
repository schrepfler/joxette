package com.joxette.telemetry.read;

import com.joxette.api.error.ResourceNotFoundException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Turns telemetry-lake rows into API DTOs. All queries go through {@link TelemetryQueryExecutor}. */
public class TelemetryQueryService implements LiveQueries {

    /** Extra history scanned before {@code from} so the first counter point has a baseline. */
    static final Duration COUNTER_LOOKBACK = Duration.ofSeconds(60);

    /** Spans read per trace; one more is fetched to detect truncation. */
    static final int MAX_TRACE_SPANS = 10_000;
    /** The flow map's structure (edges from sampled spans) looks back at least this far. */
    static final Duration FLOW_STRUCTURE_MIN = Duration.ofMinutes(15);
    private static final String[] KINDS = {"UNSPECIFIED", "INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER"};
    private static final String[] STATUSES = {"UNSET", "OK", "ERROR"};
    private static final TypeReference<Map<String, Object>> MAP = new TypeReference<>() {};
    private static final TypeReference<List<Map<String, Object>>> LIST = new TypeReference<>() {};

    private final TelemetryQueryExecutor executor;
    private final TelemetrySql sql;
    private final ObjectMapper json;

    public TelemetryQueryService(TelemetryQueryExecutor executor, TelemetrySql sql, ObjectMapper json) {
        this.executor = executor;
        this.sql = sql;
        this.json = json;
    }

    private record KindInfo(MetricKind kind, String unit, String source) {}

    public MetricSeries series(MetricSeriesQuery q) {
        return series(q, Instant.now());
    }

    /**
     * {@code now} is the wall-clock time of the request: nothing can have been recorded after it,
     * so it bounds how much of a still-filling bucket has really elapsed. (The window end {@code to}
     * would be wrong for a window reaching into the future.)
     */
    MetricSeries series(MetricSeriesQuery q, Instant now) {
        KindInfo kind = kind(q);
        List<SeriesBucket> data = kind == null ? List.of() : rawBuckets(q, kind, now);
        return new MetricSeries(q.name(), q.tags(), kind == null ? null : kind.kind(), kind == null ? null : kind.unit(),
                q.stepSeconds(), q.from(), q.to(), fillGaps(q, data));
    }

    @Override
    public List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now) {
        long step = key.stepSeconds();
        Instant end = MetricSeriesQuery.floor(now, step).plusSeconds(step);
        MetricSeriesQuery q = new MetricSeriesQuery(key.name(), key.tags(), end.minusSeconds(2 * step), end, step, key.agg());
        KindInfo kind = kind(q);
        return kind == null ? List.of() : rawBuckets(q, kind, now);
    }

    @Override
    public long snapshotId() {
        return executor.query(sql.snapshotId(), rs -> rs.next() ? rs.getLong(1) : 0L);
    }

    private record SpanRow(String spanId, String parentSpanId, String name, String instanceId, int kind, int status,
                           String statusMessage, Instant start, long durationNanos, String attributes, String events) {}

    public TraceView trace(String traceId) {
        List<SpanRow> rows = executor.query(sql.trace(traceId, MAX_TRACE_SPANS + 1), rs -> {
            List<SpanRow> out = new ArrayList<>();
            while (rs.next()) {
                out.add(new SpanRow(rs.getString("span_id"), blankToNull(rs.getString("parent_span_id")),
                        rs.getString("name"), rs.getString("service_instance_id"), rs.getInt("kind"),
                        rs.getInt("status_code"), rs.getString("status_status_message"),
                        instant(rs, "start_time_unix_nano"), rs.getLong("duration_time_unix_nano"),
                        rs.getString("span_attributes"), rs.getString("events_json")));
            }
            return out;
        });
        if (rows.isEmpty()) throw ResourceNotFoundException.trace(traceId);
        boolean truncated = rows.size() > MAX_TRACE_SPANS;
        if (truncated) rows = rows.subList(0, MAX_TRACE_SPANS);

        // The collector delivers at least once: keep the first row per span id.
        Map<String, SpanRow> unique = new LinkedHashMap<>();
        for (SpanRow r : rows) unique.putIfAbsent(r.spanId(), r);
        rows = new ArrayList<>(unique.values());

        Instant start = rows.stream().map(SpanRow::start).min(Comparator.naturalOrder()).orElseThrow();
        long end = rows.stream().mapToLong(r -> nanosSince(start, r.start()) + r.durationNanos()).max().orElse(0);
        Map<String, List<SpanRow>> children = new HashMap<>();
        List<SpanRow> roots = new ArrayList<>();
        for (SpanRow r : rows) {
            String parent = r.parentSpanId();
            if (parent == null || parent.equals(r.spanId()) || !unique.containsKey(parent)) roots.add(r);
            else children.computeIfAbsent(parent, k -> new ArrayList<>()).add(r);
        }
        return new TraceView(traceId, start, end, rows.size(), truncated, buildTree(rows, roots, children, start));
    }

    /**
     * Builds the forest iteratively (traces can be thousands of levels deep). Rows not reachable from
     * a root, such as members of a parent cycle, are promoted to roots so no span disappears.
     */
    private List<SpanNode> buildTree(List<SpanRow> rows, List<SpanRow> roots, Map<String, List<SpanRow>> children,
                                     Instant start) {
        roots.sort(SPAN_ORDER);
        List<SpanRow> rootRows = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        List<SpanRow> preorder = new ArrayList<>();
        Map<String, List<SpanRow>> treeKids = new HashMap<>();
        ArrayDeque<SpanRow> stack = new ArrayDeque<>();
        List<SpanRow> pending = new ArrayList<>(roots);
        List<SpanRow> byStart = rows.stream().sorted(SPAN_ORDER).toList();
        int next = 0;
        while (true) {
            for (SpanRow root : pending) {
                if (!visited.add(root.spanId())) continue;
                rootRows.add(root);
                stack.push(root);
                while (!stack.isEmpty()) {
                    SpanRow r = stack.pop();
                    preorder.add(r);
                    for (SpanRow c : children.getOrDefault(r.spanId(), List.of())) {
                        if (visited.add(c.spanId())) {
                            treeKids.computeIfAbsent(r.spanId(), k -> new ArrayList<>()).add(c);
                            stack.push(c);
                        }
                    }
                }
            }
            while (next < byStart.size() && visited.contains(byStart.get(next).spanId())) next++;
            if (next >= byStart.size()) break;
            pending = List.of(byStart.get(next));
        }
        Map<String, SpanNode> built = new HashMap<>();
        for (int i = preorder.size() - 1; i >= 0; i--) {
            SpanRow r = preorder.get(i);
            List<SpanNode> kids = treeKids.getOrDefault(r.spanId(), List.of()).stream()
                    .sorted(SPAN_ORDER).map(c -> built.get(c.spanId())).toList();
            built.put(r.spanId(), new SpanNode(r.spanId(), r.parentSpanId(), r.name(), r.instanceId(), kind(r.kind()),
                    status(r.status()), blankToNull(r.statusMessage()), r.start(), nanosSince(start, r.start()),
                    r.durationNanos(), parse(r.attributes(), MAP, Map.of()), parse(r.events(), LIST, List.of()), kids));
        }
        return rootRows.stream().sorted(SPAN_ORDER).map(r -> built.get(r.spanId())).toList();
    }

    public List<TraceSummary> traces(Instant from, Instant to, String name, int limit) {
        return executor.query(sql.traceList(from, to, name, limit), rs -> {
            List<TraceSummary> out = new ArrayList<>();
            while (rs.next()) {
                String runId = rs.getString("run_id");
                out.add(new TraceSummary(rs.getString("trace_id"), rs.getString("name"),
                        rs.getString("service_instance_id"), status(rs.getInt("status_code")),
                        instant(rs, "start_time_unix_nano"), rs.getLong("duration_time_unix_nano"),
                        parseRunId(runId)));
            }
            return out;
        });
    }

    @Override
    public FlowGraph flow(Instant from, Instant to) {
        Duration window = Duration.between(from, to);
        Instant structureFrom = to.minus(window.compareTo(FLOW_STRUCTURE_MIN) > 0 ? window : FLOW_STRUCTURE_MIN);
        record Structure(String instance, String topic, String tables) {}
        record Records(String instance, String topic, double records) {}

        List<Records> records = executor.query(sql.flowRecords(from, to, from.minus(COUNTER_LOOKBACK)), rs -> {
            List<Records> out = new ArrayList<>();
            while (rs.next()) out.add(new Records(rs.getString("instance"), rs.getString("topic"), rs.getDouble("records")));
            return out;
        });
        List<Structure> structure = executor.query(sql.flowStructure(structureFrom, to), rs -> {
            List<Structure> out = new ArrayList<>();
            while (rs.next()) out.add(new Structure(rs.getString("instance"), rs.getString("topic"), rs.getString("tables")));
            return out;
        });

        double seconds = Math.max(1.0, window.toMillis() / 1000.0);
        TreeMap<String, FlowNode> nodes = new TreeMap<>();
        Map<String, FlowEdge> edges = new LinkedHashMap<>();
        for (Records r : records) {
            if (r.topic() == null) continue;
            String instance = node(nodes, "instance", r.instance() == null ? "unknown" : r.instance());
            String topic = node(nodes, "topic", r.topic());
            edges.put(instance + "->" + topic, new FlowEdge(instance + "->" + topic, instance, topic, r.records() / seconds));
        }
        for (Structure s : structure) {
            if (s.topic() == null) continue;
            String instance = node(nodes, "instance", s.instance() == null ? "unknown" : s.instance());
            String topic = node(nodes, "topic", s.topic());
            edges.putIfAbsent(instance + "->" + topic, new FlowEdge(instance + "->" + topic, instance, topic, null));
            if (s.tables() == null) continue;
            for (String table : s.tables().split(",")) {
                if (table.isBlank()) continue;
                String t = node(nodes, "table", table.strip());
                edges.putIfAbsent(topic + "->" + t, new FlowEdge(topic + "->" + t, topic, t, null));
            }
        }
        List<FlowEdge> sorted = edges.values().stream().sorted(Comparator.comparing(FlowEdge::id)).toList();
        return new FlowGraph(from, to, List.copyOf(nodes.values()), sorted);
    }

    private static final Comparator<SpanRow> SPAN_ORDER =
            Comparator.comparing(SpanRow::start).thenComparing(SpanRow::spanId);

    private static String node(Map<String, FlowNode> nodes, String kind, String label) {
        String id = kind + ":" + label;
        nodes.putIfAbsent(id, new FlowNode(id, kind, label));
        return id;
    }

    private <T> T parse(String text, TypeReference<T> type, T empty) {
        if (text == null || text.isBlank()) return empty;
        try {
            return json.readValue(text, type);
        } catch (JacksonException e) {
            return empty;
        }
    }

    private static long nanosSince(Instant start, Instant t) {
        return Duration.between(start, t).toNanos();
    }

    private static String kind(int k) {
        return k >= 0 && k < KINDS.length ? KINDS[k] : "UNSPECIFIED";
    }

    private static String status(int s) {
        return s >= 0 && s < STATUSES.length ? STATUSES[s] : "UNSET";
    }

    private KindInfo kind(MetricSeriesQuery q) {
        return executor.query(sql.metricKind(q.name(), q.from().minus(COUNTER_LOOKBACK), q.to()), rs -> rs.next()
                ? new KindInfo(MetricKind.valueOf(rs.getString("kind")), blankToNull(rs.getString("unit")),
                        rs.getString("source"))
                : null);
    }

    private List<SeriesBucket> rawBuckets(MetricSeriesQuery q, KindInfo kind, Instant now) {
        SqlQuery query = switch (kind.kind()) {
            case COUNTER -> sql.counterSeries(q, q.from().minus(COUNTER_LOOKBACK), now);
            case GAUGE -> sql.gaugeSeries(q, kind.source().equals("sum") ? "otlp_metrics_sum" : "otlp_metrics_gauge");
            case HISTOGRAM -> sql.histogramSeries(q, q.from().minus(COUNTER_LOOKBACK));
        };
        return executor.query(query, rs -> {
            List<SeriesBucket> out = new ArrayList<>();
            while (rs.next()) {
                Double value = nullableDouble(rs, "value");
                if (value == null) continue;
                out.add(new SeriesBucket(instant(rs, "t"), value, nullableDouble(rs, "min"), nullableDouble(rs, "max")));
            }
            return out;
        });
    }

    private static List<SeriesBucket> fillGaps(MetricSeriesQuery q, List<SeriesBucket> data) {
        Map<Instant, SeriesBucket> byTime = new HashMap<>();
        data.forEach(b -> byTime.put(b.t(), b));
        List<SeriesBucket> out = new ArrayList<>();
        for (Instant t = q.from(); t.isBefore(q.to()); t = t.plusSeconds(q.stepSeconds())) {
            SeriesBucket b = byTime.get(t);
            out.add(b != null ? b : new SeriesBucket(t, null, null, null));
        }
        return out;
    }

    /** Integer strings only; anything else (e.g. "42.0", "abc") is no run id. */
    static Long parseRunId(String s) {
        if (s == null) return null;
        try {
            return Long.valueOf(s.strip());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Instant instant(ResultSet rs, String col) throws SQLException {
        LocalDateTime t = rs.getObject(col, LocalDateTime.class);
        return t == null ? null : t.toInstant(ZoneOffset.UTC);
    }

    static Double nullableDouble(ResultSet rs, String col) throws SQLException {
        double v = rs.getDouble(col);
        return rs.wasNull() ? null : v;
    }

    static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }
}
