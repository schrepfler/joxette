package com.joxette.bench.query;

import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.query.BenchCase.FilterKind;
import com.joxette.bench.query.BenchCase.Frequency;
import com.joxette.bench.query.BenchCase.Window;
import com.joxette.timeline.StreamSql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Picks filter values by measured frequency (spec 6.3): the value whose share of the window's general rows is closest to
 * the target share (closest by ratio, ties to the more frequent value, then the smaller one), counted on decoded rows
 * (the L0 reading, whatever the lake's layout) in the case's window. A value more than ×{@value #FACTOR} away from the
 * target is no value: the case is recorded {@code skipped} ({@link Selection#skipReason()}), never run with a value of
 * another meaning or another window (Review Focus 4).
 *
 * <ul>
 *   <li>string / long field: {@code TRY(json_extract_string(TRY(decode(kafka_value)), path))}, the timeline's decode;</li>
 *   <li>entity: the distinct (partition, offset) messages per {@code entity_id} in the entity table, in the window;</li>
 *   <li>{@code hide} the string: the {@code only} string value.</li>
 *   <li>Values no filter chip can carry (empty, {@code (none)}) are left out.</li>
 * </ul>
 * Counts per (lake, kind, window) are kept, so the three frequencies cost one scan.
 */
public final class ValuePicker {

    static final double FACTOR = 3.0;

    public record PickedValue(String value, double share) {}

    /** The closest value (null when the window has none at all) to {@code target}. */
    public record Selection(PickedValue closest, double target) {

        public boolean within() {
            return closest != null && closest.share() >= target / FACTOR && closest.share() <= target * FACTOR;
        }

        public Optional<PickedValue> value() {
            return within() ? Optional.of(closest) : Optional.empty();
        }

        /** {@code no value at <target> (closest <share>)}. */
        public String skipReason() {
            return "no value at " + percent(target) + (closest == null ? " (no values)" : " (closest " + percent(closest.share()) + ")");
        }
    }

    private record Counts(long total, List<Map.Entry<String, Long>> values) {}

    private final Map<String, Counts> cache = new HashMap<>();

    public Optional<PickedValue> pick(Connection conn, BuiltLake lake, FilterKind kind, Frequency frequency, Window window)
            throws SQLException {
        return select(conn, lake, kind, frequency, window).value();
    }

    public Selection select(Connection conn, BuiltLake lake, FilterKind kind, Frequency frequency, Window window)
            throws SQLException {
        if (kind == FilterKind.NONE) throw new IllegalArgumentException("FilterKind.NONE takes no value");
        Counts counts = counts(conn, lake, kind.valueKind(), window);
        double target = frequency.share();
        PickedValue best = null;
        long bestN = 0;
        double bestDistance = Double.MAX_VALUE;
        for (Map.Entry<String, Long> e : counts.values()) {
            double share = (double) e.getValue() / counts.total();
            double distance = Math.abs(Math.log(share / target));
            boolean better = distance < bestDistance
                    || distance == bestDistance && (e.getValue() > bestN
                    || e.getValue() == bestN && e.getKey().compareTo(best.value()) < 0);
            if (better) {
                best = new PickedValue(e.getKey(), share);
                bestN = e.getValue();
                bestDistance = distance;
            }
        }
        return new Selection(best, target);
    }

    private Counts counts(Connection conn, BuiltLake lake, FilterKind kind, Window window) throws SQLException {
        String key = lake.catalogFile() + "|" + lake.state() + "|" + kind + "|" + window;
        Counts cached = cache.get(key);
        if (cached != null) return cached;
        Instant from = window.from(lake.newest());
        Instant to = window.to(lake.newest());
        String general = "lake.main." + lake.generalTable();
        String w = " WHERE kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))"
                + " AND kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))";
        long total;
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM " + general + w)) {
            ps.setLong(1, StreamSql.micros(from));
            ps.setLong(2, StreamSql.micros(to));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                total = rs.getLong(1);
            }
        }
        QueryFactory.Fields fields = QueryFactory.Fields.of(lake.plan());
        String sql;
        String path = null;
        if (kind == FilterKind.ONLY_ENTITY) {
            sql = "SELECT entity_id, count(DISTINCT (kafka_partition, kafka_offset)) FROM lake.main.entity_"
                    + fields.entityType() + w + " AND topic = ? GROUP BY 1";
        } else {
            path = (kind == FilterKind.ONLY_LONG ? fields.longField() : fields.stringField()).expression();
            sql = "SELECT v, count(*) FROM (SELECT TRY(json_extract_string(" + "TRY(decode(kafka_value))" + ", ?)) AS v FROM "
                    + general + w + ") WHERE v IS NOT NULL AND v <> '' AND v <> '(none)' GROUP BY 1";
        }
        List<Map.Entry<String, Long>> values = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int i = 1;
            if (path != null) ps.setString(i++, path);
            ps.setLong(i++, StreamSql.micros(from));
            ps.setLong(i++, StreamSql.micros(to));
            if (path == null) ps.setString(i, lake.topic());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) values.add(Map.entry(rs.getString(1), rs.getLong(2)));
            }
        }
        Counts counts = new Counts(total, values);
        cache.put(key, counts);
        return counts;
    }

    static String percent(double share) {
        return String.format(Locale.ROOT, "%.3g %%", share * 100);
    }
}
