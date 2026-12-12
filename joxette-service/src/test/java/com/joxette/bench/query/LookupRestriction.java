package com.joxette.bench.query;

import com.joxette.bench.lake.IxLookupWriter;
import com.joxette.timeline.ArmSql;
import com.joxette.timeline.IndexArmPredicates;
import com.joxette.timeline.StreamSql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * L3's restriction (spec 6.1), for one statement with one {@code only} filter: read {@code ix_lookup} for the filter's
 * (member, value), then restrict the general table's base scan to the {@code recorded_at} days the lookup names and, with
 * at most {@value #MAX_RANGES} (day, partition) groups, to their {@code (kafka_partition, kafka_offset)} ranges.
 *
 * <ul>
 *   <li>The lookup is append-only (one row per member, value, day and partition per batch): the read aggregates
 *       {@code min(min_offset)}, {@code max(max_offset)}, {@code sum(row_count)} per (day, partition).</li>
 *   <li>Rows with {@code value} NULL mean "unknown, may match" (skipped or no metadata) and are always included.</li>
 *   <li>No lookup row at all: no row of the table can match, the scan gets {@code AND FALSE}.</li>
 *   <li>Only the general table of {@link Request#topic} is restricted ({@link #baseRestriction} gets its topic; entity
 *       tables get null). Arms are never active for L3 (the L0 data has no metadata), so the arm conditions are
 *       {@link IndexArmPredicates#METADATA}'s, unused.</li>
 *   <li>Prototype assumption (spec 6.1: correct for the benchmark's data): {@code recorded_at} is within a day of
 *       {@code kafka_timestamp}, so the lookup is read for the window's days ± 1. The result check against L0 proves the
 *       answers unchanged on the benchmark data.</li>
 * </ul>
 * A necessary condition of the filter, so it never changes an answer; never used for range, record, fieldsSample or
 * headerKeys (the {@link BenchQuery} builds one statement with it).
 */
public final class LookupRestriction implements IndexArmPredicates {

    static final int MAX_RANGES = 64;
    private static final long DAY_MICROS = 86_400_000_000L;

    /** What one statement's restriction is read for: the filter's member ({@code entity:<type>}, {@code json:<path>}) and value. */
    public record Request(String topic, String member, String value, Instant from, Instant to) {
        public Request {
            Objects.requireNonNull(topic);
            Objects.requireNonNull(member);
            Objects.requireNonNull(value);
        }
    }

    /** One (day, partition) group of the lookup. */
    record Range(int epochDay, int partition, long minOffset, long maxOffset, long rows) {}

    private final String topic;
    private final List<Range> ranges;

    LookupRestriction(String topic, List<Range> ranges) {
        this.topic = topic;
        this.ranges = List.copyOf(ranges);
    }

    /** Reads the lookup for {@code r} on {@code conn} (the lake attached as {@code lake}). */
    public static LookupRestriction read(Connection conn, Request r) throws SQLException {
        String sql = "SELECT epoch_day, kafka_partition, min(min_offset), max(max_offset), sum(row_count)"
                + " FROM lake.main." + IxLookupWriter.TABLE
                + " WHERE topic = ? AND member = ? AND (value = ? OR value IS NULL) AND epoch_day BETWEEN ? AND ?"
                + " GROUP BY epoch_day, kafka_partition ORDER BY epoch_day, kafka_partition";
        List<Range> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, r.topic());
            ps.setString(2, r.member());
            ps.setString(3, r.value());
            ps.setInt(4, epochDay(r.from()) - 1);
            ps.setInt(5, epochDay(r.to()) + 1);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new Range(rs.getInt(1), rs.getInt(2), rs.getLong(3), rs.getLong(4), rs.getLong(5)));
                }
            }
        }
        return new LookupRestriction(r.topic(), out);
    }

    List<Range> ranges() {
        return ranges;
    }

    @Override
    public void baseRestriction(ArmSql s, String scanTopic) {
        if (scanTopic == null || !scanTopic.equals(topic)) return;
        if (ranges.isEmpty()) {
            s.text(" AND FALSE");
            return;
        }
        // contiguous day runs, as recorded_at ranges (min/max statistics prune files and row groups on them)
        List<int[]> runs = new ArrayList<>();
        for (Range r : ranges) {
            int[] last = runs.isEmpty() ? null : runs.getLast();
            if (last != null && r.epochDay() <= last[1] + 1) last[1] = Math.max(last[1], r.epochDay());
            else runs.add(new int[] {r.epochDay(), r.epochDay()});
        }
        s.text(" AND (");
        for (int i = 0; i < runs.size(); i++) {
            if (i > 0) s.text(" OR ");
            s.text("(recorded_at >= make_timestamptz(");
            s.param("CAST(? AS BIGINT)", runs.get(i)[0] * DAY_MICROS);
            s.text(") AND recorded_at < make_timestamptz(");
            s.param("CAST(? AS BIGINT)", (runs.get(i)[1] + 1L) * DAY_MICROS);
            s.text("))");
        }
        s.text(")");
        if (ranges.size() > MAX_RANGES) return;
        s.text(" AND (");
        for (int i = 0; i < ranges.size(); i++) {
            Range r = ranges.get(i);
            if (i > 0) s.text(" OR ");
            s.text("(kafka_partition = ");
            s.param("CAST(? AS INTEGER)", r.partition());
            s.text(" AND kafka_offset BETWEEN ");
            s.param("CAST(? AS BIGINT)", r.minOffset());
            s.text(" AND ");
            s.param("CAST(? AS BIGINT)", r.maxOffset());
            s.text(")");
        }
        s.text(")");
    }

    @Override
    public void armI(ArmSql s, List<String> stamps, String scanTopic) {
        METADATA.armI(s, stamps, scanTopic);
    }

    @Override
    public void armF(ArmSql s, List<String> stamps, String scanTopic) {
        METADATA.armF(s, stamps, scanTopic);
    }

    static int epochDay(Instant t) {
        return Math.toIntExact(Math.floorDiv(StreamSql.micros(t), DAY_MICROS));
    }

    @Override
    public String toString() {
        return "LookupRestriction[" + topic + ", " + ranges.size() + " ranges]";
    }
}
