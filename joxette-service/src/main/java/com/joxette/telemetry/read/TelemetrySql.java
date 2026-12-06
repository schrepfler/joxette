package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import static com.joxette.telemetry.read.SqlVariables.ref;

/**
 * Every telemetry query. {@code prefix} is the schema the otlp tables live in:
 * {@value #QUACK_PREFIX} over Quack, {@code main} for the local unit-test lake.
 * All user input is bound with {@link SqlVariables}; only validated ints are inlined.
 */
public final class TelemetrySql {

    public static final String QUACK_PREFIX = TelemetryQueryClient.ALIAS + ".tlake.main";
    static final String EPOCH = "TIMESTAMP '1970-01-01 00:00:00'";

    private final String prefix;

    public TelemetrySql(String prefix) {
        if (!prefix.matches("[a-z_][a-z0-9_.]*")) throw new IllegalArgumentException("Bad table prefix: " + prefix);
        this.prefix = prefix;
    }

    /** {@code SELECT max(snapshot_id)} of the lake catalog (prefix without {@code .main}). */
    public SqlQuery snapshotId() {
        if (!prefix.endsWith(".main")) throw new IllegalStateException("No lake catalog for prefix " + prefix);
        String catalog = prefix.substring(0, prefix.length() - ".main".length());
        return new SqlQuery("SELECT max(snapshot_id) FROM " + catalog + ".snapshots()", Map.of());
    }

    /** One row (kind, unit, source) for the first table holding {@code name} in the window, or none. */
    public SqlQuery metricKind(String name, Instant scanFrom, Instant to) {
        Map<String, Object> p = new LinkedHashMap<>();
        String sumWhere = filter(p, name, Map.of(), scanFrom, to);
        String sql = """
                SELECT kind, unit, source FROM (
                  SELECT CASE WHEN bool_or(m.is_monotonic) THEN 'COUNTER' ELSE 'GAUGE' END AS kind,
                         any_value(m.unit) AS unit, 'sum' AS source, count(*) AS n, 1 AS pref
                  FROM %1$s.otlp_metrics_sum m%2$s
                  UNION ALL
                  SELECT 'GAUGE', any_value(m.unit), 'gauge', count(*), 2 FROM %1$s.otlp_metrics_gauge m%2$s
                  UNION ALL
                  SELECT 'HISTOGRAM', any_value(m.unit), 'histogram', count(*), 3 FROM %1$s.otlp_metrics_histogram m%2$s
                ) WHERE n > 0 ORDER BY pref LIMIT 1
                """.formatted(prefix, sumWhere);
        return new SqlQuery(sql, p);
    }

    /**
     * Monotonic cumulative sum → per-second rate per bucket. A bucket containing a series' first
     * point reports records divided by the step (a full-bucket rate), since the counter's own
     * start time may be milliseconds before that point. That floor is capped at the wall-clock time
     * already elapsed inside the bucket ({@code now - bucket start}), so a still-filling bucket shows
     * its true rate and a closed bucket is unchanged; other buckets report records divided by
     * the elapsed time they cover. Zero elapsed time yields NULL, never inf/NaN.
     */
    public SqlQuery counterSeries(MetricSeriesQuery q, Instant scanFrom, Instant now) {
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, q.name(), q.tags(), scanFrom, q.to());
        p.put("from", q.from());
        p.put("step", q.stepSeconds());
        p.put("now", now);
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs,
                         m.start_time_unix_nano AS st, m.time_unix_nano AS ts,
                         coalesce(m.double_value, CAST(m.int_value AS DOUBLE)) AS v
                  FROM %s.otlp_metrics_sum m%s
                ), deltas AS (%s)
                , per_series AS (
                  SELECT time_bucket(to_seconds(%s), ts, %s) AS t, sid, attrs,
                         sum(d) / nullif(greatest(sum(elapsed),
                              CASE WHEN bool_or(first_pt) THEN least(CAST(%s AS DOUBLE), greatest(epoch(%s) - epoch(time_bucket(to_seconds(%s), min(ts), %s)), 0)) ELSE 0 END), 0) AS rate
                  FROM deltas WHERE ts >= %s AND d IS NOT NULL
                  GROUP BY ALL
                )
                SELECT t, sum(rate) AS value, CAST(NULL AS DOUBLE) AS min, CAST(NULL AS DOUBLE) AS max
                FROM per_series WHERE rate IS NOT NULL
                GROUP BY 1 ORDER BY 1
                """.formatted(prefix, where, deltas("v", "d"), ref("step"), EPOCH, ref("step"), ref("now"), ref("step"), EPOCH, ref("from"));
        return new SqlQuery(sql, p);
    }

    /**
     * Gauge (or non-monotonic sum) → avg/min/max per bucket. {@code table} is the source table.
     * Two stages: avg/min/max per series (instance plus attributes) within the bucket, then each
     * combined across series by {@code q.agg()} (sum, avg or max). A bucket with no series is absent.
     */
    public SqlQuery gaugeSeries(MetricSeriesQuery q, String table) {
        if (!table.equals("otlp_metrics_gauge") && !table.equals("otlp_metrics_sum")) {
            throw new IllegalArgumentException("Not a gauge table: " + table);
        }
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, q.name(), q.tags(), q.from(), q.to());
        p.put("step", q.stepSeconds());
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs, m.time_unix_nano AS ts,
                         coalesce(m.double_value, CAST(m.int_value AS DOUBLE)) AS v
                  FROM %s.%s m%s
                )
                , per_series AS (
                  SELECT time_bucket(to_seconds(%s), ts, %s) AS t, sid, attrs,
                         avg(v) AS a, min(v) AS lo, max(v) AS hi
                  FROM pts GROUP BY ALL
                )
                SELECT t, AGG(a) AS value, AGG(lo) AS min, AGG(hi) AS max
                FROM per_series GROUP BY 1 ORDER BY 1
                """.formatted(prefix, table, where, ref("step"), EPOCH).replace("AGG(", q.agg().wire() + "(");
        return new SqlQuery(sql, p);
    }

    /** Cumulative histogram → mean (Δsum / Δcount) per bucket. */
    public SqlQuery histogramSeries(MetricSeriesQuery q, Instant scanFrom) {
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, q.name(), q.tags(), scanFrom, q.to());
        p.put("from", q.from());
        p.put("step", q.stepSeconds());
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs,
                         m.start_time_unix_nano AS st, m.time_unix_nano AS ts,
                         CAST(m."count" AS DOUBLE) AS c, m."sum" AS s
                  FROM %s.otlp_metrics_histogram m%s
                ), deltas AS (
                  SELECT ts,
                    CASE WHEN prev_c IS NULL THEN CASE WHEN st >= %s THEN c END
                         WHEN c < prev_c OR st IS DISTINCT FROM prev_st THEN c
                         ELSE c - prev_c END AS dc,
                    CASE WHEN prev_c IS NULL THEN CASE WHEN st >= %s THEN s END
                         WHEN c < prev_c OR st IS DISTINCT FROM prev_st THEN s
                         ELSE s - prev_s END AS ds
                  FROM (SELECT *, lag(c) OVER w AS prev_c, lag(s) OVER w AS prev_s, lag(st) OVER w AS prev_st
                        FROM pts WINDOW w AS (PARTITION BY sid, attrs ORDER BY ts, st, c, s))
                )
                SELECT time_bucket(to_seconds(%s), ts, %s) AS t,
                       sum(ds) / nullif(sum(dc), 0) AS value, CAST(NULL AS DOUBLE) AS min, CAST(NULL AS DOUBLE) AS max
                FROM deltas WHERE ts >= %s AND dc IS NOT NULL
                GROUP BY 1 ORDER BY 1
                """.formatted(prefix, where, ref("scan_from"), ref("scan_from"), ref("step"), EPOCH, ref("from"));
        return new SqlQuery(sql, p);
    }

    /** All spans of one trace, oldest first, at most {@code maxRows}. */
    public SqlQuery trace(String traceId, int maxRows) {
        String sql = """
                SELECT span_id, parent_span_id, name, service_instance_id, kind, status_code, status_status_message,
                       start_time_unix_nano, duration_time_unix_nano, span_attributes, events_json
                FROM %s.otlp_traces WHERE trace_id = %s
                ORDER BY start_time_unix_nano, span_id LIMIT %d
                """.formatted(prefix, ref("trace_id"), maxRows);
        return new SqlQuery(sql, Map.of("trace_id", traceId));
    }

    /** Root spans in [from, to), newest first; {@code name} null means all. */
    public SqlQuery traceList(Instant from, Instant to, String name, int limit) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("from", from);
        p.put("to", to);
        String nameFilter = "";
        if (name != null) {
            p.put("name", name);
            nameFilter = " AND name = " + ref("name");
        }
        String sql = """
                SELECT trace_id, name, service_instance_id, status_code, start_time_unix_nano, duration_time_unix_nano,
                       json_extract_string(span_attributes, '$."joxette.run.id"') AS run_id
                FROM %s.otlp_traces
                WHERE (parent_span_id IS NULL OR parent_span_id = '')
                  AND start_time_unix_nano >= %s AND start_time_unix_nano < %s%s
                ORDER BY start_time_unix_nano DESC LIMIT %d
                """.formatted(prefix, ref("from"), ref("to"), nameFilter, limit);
        return new SqlQuery(sql, p);
    }

    /** (instance, topic, tables, spans) from joxette.write spans in [from, to). */
    public SqlQuery flowStructure(Instant from, Instant to) {
        String sql = """
                SELECT service_instance_id AS instance,
                       json_extract_string(span_attributes, '$.topic') AS topic,
                       json_extract_string(span_attributes, '$.tables') AS tables,
                       count(*) AS spans
                FROM %s.otlp_traces
                WHERE name = 'joxette.write' AND start_time_unix_nano >= %s AND start_time_unix_nano < %s
                GROUP BY ALL
                """.formatted(prefix, ref("from"), ref("to"));
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("from", from);
        p.put("to", to);
        return new SqlQuery(sql, p);
    }

    /** (instance, topic, records) written in [from, to) from the cumulative written counter. */
    public SqlQuery flowRecords(Instant from, Instant to, Instant scanFrom) {
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, TelemetryMetricNames.MESSAGES_WRITTEN, Map.of(), scanFrom, to);
        p.put("from", from);
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs,
                         m.start_time_unix_nano AS st, m.time_unix_nano AS ts,
                         coalesce(m.double_value, CAST(m.int_value AS DOUBLE)) AS v
                  FROM %s.otlp_metrics_sum m%s
                ), deltas AS (%s)
                SELECT sid AS instance, json_extract_string(attrs, '$.topic') AS topic, sum(d) AS records
                FROM deltas WHERE ts >= %s AND d IS NOT NULL
                GROUP BY ALL
                """.formatted(prefix, where, deltas("v", "d"), ref("from"));
        return new SqlQuery(sql, p);
    }

    /**
     * Per-series deltas of a cumulative value column. A point with no predecessor counts in
     * full only if its series started inside the scan window; a drop or a new start time is
     * a reset, whose delta is the new value. A reset's elapsed time runs from the counter's new
     * start (never from the last point before a restart), and a reset is treated like a first
     * point (step floor), so a live tail that cannot see the pre-restart point agrees with history.
     */
    private static String deltas(String value, String delta) {
        return """
                  SELECT sid, attrs, ts,
                         CASE WHEN prev_v IS NULL THEN CASE WHEN st >= %3$s THEN %1$s END
                              WHEN %1$s < prev_v OR st IS DISTINCT FROM prev_st THEN %1$s
                              ELSE %1$s - prev_v END AS %2$s,
                         CASE WHEN prev_v IS NULL THEN CASE WHEN st >= %3$s THEN epoch(ts) - epoch(st) END
                              WHEN %1$s < prev_v OR st IS DISTINCT FROM prev_st
                                   THEN epoch(ts) - epoch(greatest(st, prev_ts))
                              ELSE epoch(ts) - epoch(prev_ts) END AS elapsed,
                         prev_v IS NULL OR %1$s < prev_v OR st IS DISTINCT FROM prev_st AS first_pt
                  FROM (SELECT *, lag(%1$s) OVER w AS prev_v, lag(st) OVER w AS prev_st, lag(ts) OVER w AS prev_ts
                        FROM pts WINDOW w AS (PARTITION BY sid, attrs ORDER BY ts, st, %1$s))
                """.formatted(value, delta, ref("scan_from"));
    }

    /** WHERE clause on alias {@code m}; binds name, scan_from, to and the tags. */
    private static String filter(Map<String, Object> p, String name, Map<String, String> tags, Instant scanFrom, Instant to) {
        StringBuilder sql = new StringBuilder()
                .append(" WHERE m.name = ").append(ref("name"))
                .append(" AND m.time_unix_nano >= ").append(ref("scan_from"))
                .append(" AND m.time_unix_nano < ").append(ref("to"));
        p.put("name", name);
        p.put("scan_from", scanFrom);
        p.put("to", to);
        int i = 0;
        for (Map.Entry<String, String> tag : new TreeMap<>(tags).entrySet()) {
            String value = "tag" + i + "_value";
            if (tag.getKey().equals(MetricSeriesQuery.INSTANCE_TAG)) {
                sql.append(" AND m.service_instance_id = ").append(ref(value));
            } else {
                String path = "tag" + i + "_path";
                sql.append(" AND json_extract_string(m.metric_attributes, ").append(ref(path)).append(") = ").append(ref(value));
                p.put(path, "$.\"" + tag.getKey() + "\"");
            }
            p.put(value, tag.getValue());
            i++;
        }
        return sql.toString();
    }
}
