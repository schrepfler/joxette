package com.joxette.telemetry.read;

import tools.jackson.databind.ObjectMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Turns telemetry-lake rows into API DTOs. All queries go through {@link TelemetryQueryExecutor}. */
public class TelemetryQueryService implements LiveQueries {

    /** Extra history scanned before {@code from} so the first counter point has a baseline. */
    static final Duration COUNTER_LOOKBACK = Duration.ofSeconds(60);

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
        KindInfo kind = kind(q);
        List<SeriesBucket> data = kind == null ? List.of() : rawBuckets(q, kind);
        return new MetricSeries(q.name(), q.tags(), kind == null ? null : kind.kind(), kind == null ? null : kind.unit(),
                q.stepSeconds(), q.from(), q.to(), fillGaps(q, data));
    }

    @Override
    public List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now) {
        long step = key.stepSeconds();
        Instant end = MetricSeriesQuery.floor(now, step).plusSeconds(step);
        MetricSeriesQuery q = new MetricSeriesQuery(key.name(), key.tags(), end.minusSeconds(2 * step), end, step);
        KindInfo kind = kind(q);
        return kind == null ? List.of() : rawBuckets(q, kind);
    }

    @Override
    public long snapshotId() {
        return executor.query(sql.snapshotId(), rs -> rs.next() ? rs.getLong(1) : 0L);
    }

    @Override
    public FlowGraph flow(Instant from, Instant to) {
        throw new UnsupportedOperationException("Task 4");
    }

    private KindInfo kind(MetricSeriesQuery q) {
        return executor.query(sql.metricKind(q.name(), q.from().minus(COUNTER_LOOKBACK), q.to()), rs -> rs.next()
                ? new KindInfo(MetricKind.valueOf(rs.getString("kind")), blankToNull(rs.getString("unit")),
                        rs.getString("source"))
                : null);
    }

    private List<SeriesBucket> rawBuckets(MetricSeriesQuery q, KindInfo kind) {
        SqlQuery query = switch (kind.kind()) {
            case COUNTER -> sql.counterSeries(q, q.from().minus(COUNTER_LOOKBACK));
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
