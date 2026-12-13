package com.joxette.reroute;

import com.joxette.config.DuckDBConfig;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.CatalogBackend;
import com.joxette.db.SchemaManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Plans a re-route job (spec 11.4, delta spec 5.2): cuts the window into {@link Segment}s, then per segment fills the
 * temporary tables {@code rr_positions} (the source's distinct positions in position order, numbered from 0) and
 * {@code rr_stored_<type>} (the topic's narrow entity rows of every routed and source type) and records the DuckLake
 * snapshot the scans read.
 *
 * <p>Everything runs on the job's own {@code duplicate()} of {@code rerouteDuckDbConnection} (temporary tables are per
 * connection; {@link RerouteServices#planner} builds one per job), synchronized on that connection, never on the
 * shared one.
 */
public class ReroutePlanner {

    private static final Logger log = LoggerFactory.getLogger(ReroutePlanner.class);

    /** Estimated temporary-table bytes per position and table (spec 11.4). */
    static final long BYTES_PER_POSITION = 200;
    static final long DAY_MS = 86_400_000L;
    static final String POSITIONS = "rr_positions";
    static final String STORED_PREFIX = "rr_stored_";

    private final Connection conn;
    private final JoxetteProperties.Reroute settings;
    private final Path tempDirectory;

    ReroutePlanner(Connection conn, JoxetteProperties.Reroute settings, Path tempDirectory) {
        this.conn = conn;
        this.settings = settings;
        this.tempDirectory = tempDirectory;
    }

    /** {@code <data dir>/duckdb-tmp}: next to the catalog file, else next to the config database. */
    static Path defaultTempDirectory(String catalogPath) {
        Path dataDir;
        if (":memory:".equals(catalogPath)) {
            dataDir = Path.of(System.getProperty("java.io.tmpdir"), "joxette");
        } else {
            CatalogBackend backend = CatalogBackend.detect(catalogPath);
            Path db = Path.of(DuckDBConfig.resolveMainDbPath(catalogPath, backend)).toAbsolutePath();
            dataDir = db.getParent();
        }
        return dataDir.resolve("duckdb-tmp");
    }

    // ------------------------------------------------------------------------------------------------------------
    // Segments
    // ------------------------------------------------------------------------------------------------------------

    /** Segments of {@code [from, to)} in the topic's general table (modes {@code general} and {@code both}). */
    public List<Segment> segments(String topic, Instant from, Instant to, long maxMessages) throws SQLException {
        return segments(topic, false, List.of(), from, to, maxMessages);
    }

    /**
     * Segments of {@code [from, to)} of an {@code entity_only} topic: its rows in the entity tables of
     * {@code entityTypes} (the routed and source types).
     */
    public List<Segment> segments(String topic, List<String> entityTypes, Instant from, Instant to, long maxMessages)
            throws SQLException {
        return segments(topic, true, entityTypes, from, to, maxMessages);
    }

    /**
     * The oldest {@code kafka_timestamp} of the topic's source (its general table, or for {@code entityOnly} its rows in
     * the entity tables of {@code entityTypes}), or null when the source is empty or missing: the start of a
     * whole-topic job's window (delta spec 5.2).
     */
    public Instant oldest(String topic, boolean entityOnly, List<String> entityTypes) throws SQLException {
        synchronized (conn) {
            List<Object> params = new ArrayList<>();
            String rel = relation(topic, entityOnly, entityTypes, params);
            if (rel == null) return null;
            return query("SELECT epoch_us(min(kafka_timestamp)) FROM " + rel + " s", params, rs -> {
                if (!rs.next()) return null;
                long us = rs.getLong(1);
                return rs.wasNull() ? null : Position.ofMicros(us);
            });
        }
    }

    /**
     * Days ({@code epoch_ms / 86 400 000}, UTC) are counted with one {@code count(*)} per day and packed oldest first
     * while a segment stays below {@code maxMessages} rows; a day with more rows than that is split on its position
     * order into pieces of at most {@code maxMessages} positions. Segments are contiguous: the first starts at
     * {@code from}, the last ends at {@code to}.
     */
    private List<Segment> segments(String topic, boolean entityOnly, List<String> entityTypes, Instant from, Instant to,
                                   long maxMessages) throws SQLException {
        if (maxMessages < 1) throw new IllegalArgumentException("maxMessages must be positive: " + maxMessages);
        synchronized (conn) {
            List<Object> params = new ArrayList<>();
            String rel = relation(topic, entityOnly, entityTypes, params);
            if (rel == null) return List.of();
            List<Object> dayParams = new ArrayList<>(params);
            String sql = "SELECT CAST(floor(epoch_ms(kafka_timestamp) / " + DAY_MS + ") AS BIGINT) AS day, count(*) AS n"
                    + " FROM " + rel + " s WHERE " + timeRange(from, to, dayParams) + " GROUP BY day ORDER BY day";
            List<long[]> days = query(sql, dayParams, rs -> {
                List<long[]> out = new ArrayList<>();
                while (rs.next()) out.add(new long[]{rs.getLong(1), rs.getLong(2)});
                return out;
            });
            if (days.isEmpty()) return List.of();

            // Blocks: packed consecutive days, or one oversized day
            List<long[]> blocks = new ArrayList<>();   // {firstDay, lastDay, rows}
            for (long[] d : days) {
                long[] last = blocks.isEmpty() ? null : blocks.getLast();
                boolean fits = last != null && last[2] <= maxMessages && d[1] <= maxMessages
                        && last[2] + d[1] < maxMessages;
                if (fits) {
                    last[1] = d[0];
                    last[2] += d[1];
                } else {
                    blocks.add(new long[]{d[0], d[0], d[1]});
                }
            }

            List<Segment> out = new ArrayList<>();
            for (int i = 0; i < blocks.size(); i++) {
                long[] b = blocks.get(i);
                Instant start = i == 0 ? from : Instant.ofEpochMilli(b[0] * DAY_MS);
                Instant end = i == blocks.size() - 1 ? to : Instant.ofEpochMilli(blocks.get(i + 1)[0] * DAY_MS);
                if (b[2] <= maxMessages) {
                    out.add(new Segment(topic, entityOnly, start, end, null, null, b[2]));
                } else {
                    out.addAll(split(topic, entityOnly, rel, params, start, end, b[2], maxMessages));
                }
            }
            return List.copyOf(out);
        }
    }

    /** One day's pieces of at most {@code maxMessages} positions each, in position order. */
    private List<Segment> split(String topic, boolean entityOnly, String rel, List<Object> relParams, Instant start,
                                Instant end, long rows, long maxMessages) throws SQLException {
        List<Object> params = new ArrayList<>(relParams);
        String sql = "SELECT epoch_us(ts), p, o, n FROM (SELECT ts, p, o, row_number() OVER (ORDER BY ts, p, o) - 1 AS k,"
                + " count(*) OVER () AS n FROM (SELECT DISTINCT kafka_timestamp AS ts, kafka_partition AS p,"
                + " kafka_offset AS o FROM " + rel + " s WHERE " + timeRange(start, end, params) + "))"
                + " WHERE k % " + maxMessages + " = 0 ORDER BY k";
        List<Position> starts = new ArrayList<>();
        long[] positions = {0};
        query(sql, params, rs -> {
            while (rs.next()) {
                starts.add(new Position(rs.getInt(2), rs.getLong(3), Position.ofMicros(rs.getLong(1))));
                positions[0] = rs.getLong(4);
            }
            return null;
        });
        List<Segment> out = new ArrayList<>();
        for (int k = 0; k < starts.size(); k++) {
            Position lower = k == 0 ? null : starts.get(k);
            Position upper = k == starts.size() - 1 ? null : starts.get(k + 1);
            long pieceRows = k < starts.size() - 1 ? maxMessages : positions[0] - (long) k * maxMessages;
            out.add(new Segment(topic, entityOnly, start, end, lower, upper, starts.size() == 1 ? rows : pieceRows));
        }
        return out;
    }

    // ------------------------------------------------------------------------------------------------------------
    // Planning one segment
    // ------------------------------------------------------------------------------------------------------------

    /**
     * Spec 11.4 steps 1–3 for one segment: {@code rr_positions}, one {@code rr_stored_<type>} per routed and source
     * type (all of the topic's rows of the segment, also those at positions without a source row, so they can be
     * counted {@code noSource}), and the snapshot both read, in one transaction. Replaces any earlier plan's tables.
     *
     * @throws RerouteFailure {@code temp-too-small} when positions x 200 B x (routed types + 1) exceeds
     *                        {@code joxette.reroute.temp-max}
     */
    public PlanHandle plan(Segment segment, List<String> routedTypes, List<String> sourceTypes) throws SQLException {
        List<String> routed = List.copyOf(new LinkedHashSet<>(routedTypes));
        List<String> extra = sourceTypes.stream().filter(t -> !routed.contains(t)).distinct().toList();
        List<String> all = new ArrayList<>(routed);
        all.addAll(extra);
        synchronized (conn) {
            applyTempSettings();
            exec("BEGIN TRANSACTION");
            boolean done = false;
            Map<String, String> storedTables = new LinkedHashMap<>();
            try {
                long snapshot = query("SELECT id FROM lake.current_snapshot()", List.of(),
                        rs -> rs.next() ? rs.getLong(1) : -1L);

                List<Object> params = new ArrayList<>();
                String rel = relation(segment.topic(), segment.entityOnly(), all, params);
                if (rel == null) {
                    exec("CREATE OR REPLACE TEMP TABLE " + POSITIONS + " (idx BIGINT, ts TIMESTAMPTZ, p INTEGER,"
                            + " o BIGINT, rec TIMESTAMPTZ)");
                } else {
                    String sql = "CREATE OR REPLACE TEMP TABLE " + POSITIONS + " AS SELECT"
                            + " row_number() OVER (ORDER BY ts, p, o) - 1 AS idx, ts, p, o, rec FROM ("
                            + "SELECT kafka_timestamp AS ts, kafka_partition AS p, kafka_offset AS o,"
                            + " min(recorded_at) AS rec FROM " + rel + " s WHERE " + filter(segment, params)
                            + " GROUP BY ALL) ORDER BY idx";
                    update(sql, params);
                }
                long positions = query("SELECT count(*) FROM " + POSITIONS, List.of(), rs -> rs.next() ? rs.getLong(1) : 0L);

                long estimate = positions * BYTES_PER_POSITION * (routed.size() + 1L);
                long tempMax = settings.getTempMax().toBytes();
                if (estimate > tempMax) {
                    throw new RerouteFailure("temp-too-small", "re-route needs about " + estimate
                            + " bytes of temporary storage for " + positions + " positions, more than joxette.reroute.temp-max ("
                            + tempMax + " bytes)", null);
                }

                for (String type : all) {
                    String table = STORED_PREFIX + SchemaManager.normalize(type);
                    String lake = "entity_" + SchemaManager.normalize(type);
                    if (!lakeTableExists(lake)) {
                        exec("CREATE OR REPLACE TEMP TABLE " + table + " (kafka_timestamp TIMESTAMPTZ, kafka_partition INTEGER,"
                                + " kafka_offset BIGINT,"
                                + " entity_id VARCHAR, bucket INTEGER, recorded_at TIMESTAMPTZ, message_type VARCHAR,"
                                + " metadata_json VARCHAR)");
                    } else {
                        List<Object> sp = new ArrayList<>();
                        sp.add(segment.topic());
                        String sql = "CREATE OR REPLACE TEMP TABLE " + table + " AS SELECT kafka_timestamp,"
                                + " kafka_partition, kafka_offset, entity_id, bucket, recorded_at, message_type,"
                                + " CAST(CAST(metadata AS JSON) AS VARCHAR) AS metadata_json FROM lake.main." + lake
                                + " WHERE topic = CAST(? AS VARCHAR) AND " + filter(segment, sp);
                        update(sql, sp);
                    }
                    storedTables.put(type, table);
                }
                exec("COMMIT");
                done = true;
                return new PlanHandle(conn, segment, routed, extra, snapshot, positions, storedTables);
            } finally {
                if (!done) {
                    try {
                        exec("ROLLBACK");
                    } catch (SQLException e) {
                        log.debug("Re-route plan rollback failed: {}", e.getMessage());
                    }
                    dropQuietly(conn, POSITIONS, storedTables.values());
                }
            }
        }
    }

    /**
     * {@code temp_directory} = {@link #tempDirectory} (kept when DuckDB refuses to switch, e.g. while its current one
     * is in use) and {@code max_temp_directory_size} = {@code joxette.reroute.temp-max}. Both are instance-wide. An
     * operator-set directory (not DuckDB's default) is kept, so the job's temp tables go there, and a size already
     * larger than {@code temp-max} is never lowered.
     */
    private void applyTempSettings() throws SQLException {
        String current = query("SELECT current_setting('temp_directory')", List.of(), rs -> rs.next() ? rs.getString(1) : null);
        String wanted = tempDirectory.toAbsolutePath().normalize().toString();
        if (operatorSetTempDirectory(current, wanted)) {
            log.info("Re-route: keeping the operator's DuckDB temp_directory; the job's temp tables go there");
        } else if (current == null || !current.equals(wanted)) {
            try {
                exec("SET temp_directory = " + literal(wanted));
            } catch (SQLException e) {
                log.warn("Re-route: could not set DuckDB temp_directory to '{}', keeping '{}': {}", wanted, current,
                        e.getMessage());
            }
        }
        long wantedKib = Math.max(1, settings.getTempMax().toKilobytes());
        String size = query("SELECT current_setting('max_temp_directory_size')", List.of(),
                rs -> rs.next() ? rs.getString(1) : null);
        long currentBytes = parseSize(size);
        if (currentBytes > wantedKib * 1024) {
            log.info("Re-route: keeping DuckDB max_temp_directory_size '{}' (larger than joxette.reroute.temp-max)", size);
        } else {
            exec("SET max_temp_directory_size = '" + wantedKib + "KiB'");
        }
    }

    /**
     * A {@code temp_directory} the operator chose. DuckDB's own default is {@code <database path>.tmp} (just
     * {@code .tmp} for an in-memory database), so a non-empty value that is neither ours nor ends in {@code .tmp} was
     * set explicitly (a database path ending in {@code .tmp}, then used as a custom dir, is mistaken for the default).
     */
    static boolean operatorSetTempDirectory(String current, String wanted) {
        return current != null && !current.isBlank() && !current.equals(wanted) && !current.endsWith(".tmp");
    }

    private static final java.util.regex.Pattern SIZE =
            java.util.regex.Pattern.compile("^\\s*([0-9]+(?:\\.[0-9]+)?)\\s*(bytes|[KMGT]i?B)\\s*$");

    /**
     * DuckDB's rendering of a size setting ("5.0 GiB", "4.6 GiB", "1024 bytes") in bytes; 0 for anything else, notably
     * the default "90% of available disk space", which {@code temp-max} then replaces.
     */
    static long parseSize(String text) {
        if (text == null) return 0;
        java.util.regex.Matcher m = SIZE.matcher(text);
        if (!m.matches()) return 0;
        String unit = m.group(2);
        double base = unit.contains("i") || unit.equals("bytes") ? 1024 : 1000;
        int power = unit.equals("bytes") ? 0 : "KMGT".indexOf(unit.charAt(0)) + 1;
        return (long) (Double.parseDouble(m.group(1)) * Math.pow(base, power));
    }

    // ------------------------------------------------------------------------------------------------------------
    // Plan handle and chunks
    // ------------------------------------------------------------------------------------------------------------

    /**
     * Positions {@code [startIdx, endIdx)} of {@code rr_positions}. Source rows of the chunk are those positions;
     * stored entity rows of the chunk are those after {@code storedAfter} and at or before {@code storedThrough} in
     * position order (null = unbounded), so every stored row of the segment, also one without a source position, falls
     * in exactly one chunk.
     */
    public record Chunk(long startIdx, long endIdx, Position first, Position last, Position storedAfter,
                        Position storedThrough) {
        public int size() {
            return (int) (endIdx - startIdx);
        }
    }

    /** A planned segment: its temporary tables live on the reroute connection until {@link #close()}. */
    public static final class PlanHandle implements AutoCloseable {
        private final Connection conn;
        private final Segment segment;
        private final List<String> routedTypes;
        private final List<String> extraSourceTypes;
        private final long planSnapshot;
        private final long positionCount;
        private final Map<String, String> storedTables;

        PlanHandle(Connection conn, Segment segment, List<String> routedTypes, List<String> extraSourceTypes,
                   long planSnapshot, long positionCount, Map<String, String> storedTables) {
            this.conn = conn;
            this.segment = segment;
            this.routedTypes = routedTypes;
            this.extraSourceTypes = extraSourceTypes;
            this.planSnapshot = planSnapshot;
            this.positionCount = positionCount;
            this.storedTables = Map.copyOf(storedTables);
        }

        public Segment segment() { return segment; }
        public List<String> routedTypes() { return routedTypes; }
        /** Source types that are not routed: read-only (spec 11.3). */
        public List<String> extraSourceTypes() { return extraSourceTypes; }
        /** The DuckLake snapshot id the plan's scans read. */
        public long planSnapshot() { return planSnapshot; }
        public long positionCount() { return positionCount; }
        Connection connection() { return conn; }
        /** type → its {@code rr_stored_<type>} table. */
        Map<String, String> storedTables() { return storedTables; }

        /**
         * Consecutive chunks of {@code size} positions (the last may be smaller), covering every position once, read
         * from {@code rr_positions} in one query. A segment without positions yields one empty chunk, so its stored
         * rows (all without a source) are still seen.
         */
        public Iterator<Chunk> chunks(int size) throws SQLException {
            if (size < 1) throw new IllegalArgumentException("chunk size must be positive: " + size);
            if (positionCount == 0) return List.of(new Chunk(0, 0, null, null, null, null)).iterator();
            Map<Long, Position> at = positions("idx % " + size + " = 0 OR idx % " + size + " = " + (size - 1)
                    + " OR idx = " + (positionCount - 1), List.of());
            List<Chunk> out = new ArrayList<>();
            for (long start = 0; start < positionCount; start += size) {
                out.add(chunkOf(start, Math.min(positionCount, start + size), at));
            }
            return out.iterator();
        }

        /** The chunk of up to {@code size} positions starting at {@code startIdx} (for adaptively sized chunks). */
        public Chunk chunk(long startIdx, int size) throws SQLException {
            if (size < 1) throw new IllegalArgumentException("chunk size must be positive: " + size);
            if (startIdx < 0 || startIdx >= positionCount) {
                throw new IllegalArgumentException("start " + startIdx + " outside [0, " + positionCount + ")");
            }
            long endIdx = Math.min(positionCount, startIdx + size);
            return chunkOf(startIdx, endIdx, positions("idx IN (?, ?, ?)", List.of(startIdx - 1, startIdx, endIdx - 1)));
        }

        private Chunk chunkOf(long startIdx, long endIdx, Map<Long, Position> at) {
            return new Chunk(startIdx, endIdx, at.get(startIdx), at.get(endIdx - 1),
                    startIdx == 0 ? null : at.get(startIdx - 1), endIdx == positionCount ? null : at.get(endIdx - 1));
        }

        private Map<Long, Position> positions(String where, List<Object> params) throws SQLException {
            synchronized (conn) {
                return query(conn, "SELECT idx, epoch_us(ts), p, o FROM " + POSITIONS + " WHERE " + where, params, rs -> {
                    Map<Long, Position> at = new java.util.HashMap<>();
                    while (rs.next()) {
                        at.put(rs.getLong(1), new Position(rs.getInt(3), rs.getLong(4), Position.ofMicros(rs.getLong(2))));
                    }
                    return at;
                });
            }
        }

        /** Drops the temporary tables. */
        @Override
        public void close() {
            synchronized (conn) {
                dropQuietly(conn, POSITIONS, storedTables.values());
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // SQL helpers (callers hold the connection's monitor)
    // ------------------------------------------------------------------------------------------------------------

    /**
     * The source rows as {@code (kafka_timestamp, kafka_partition, kafka_offset, recorded_at)}: the general table, or
     * the topic's rows of the existing entity tables of {@code entityTypes}; null when no table exists.
     */
    private String relation(String topic, boolean entityOnly, List<String> entityTypes, List<Object> params)
            throws SQLException {
        return relation(t -> lakeTableExists(conn, t), topic, entityOnly, entityTypes, params);
    }

    /** Whether a lake table exists. */
    @FunctionalInterface
    interface TableCheck {
        boolean exists(String table) throws SQLException;
    }

    /** {@link #relation(String, boolean, List, List)} with the table check supplied (the estimator's). */
    static String relation(TableCheck tables, String topic, boolean entityOnly, List<String> entityTypes,
                           List<Object> params) throws SQLException {
        String cols = "kafka_timestamp, kafka_partition, kafka_offset, recorded_at";
        if (!entityOnly) {
            String table = "general_" + SchemaManager.normalize(topic);
            return tables.exists(table) ? "(SELECT " + cols + " FROM lake.main." + table + ")" : null;
        }
        List<String> parts = new ArrayList<>();
        for (String type : new LinkedHashSet<>(entityTypes)) {
            String table = "entity_" + SchemaManager.normalize(type);
            if (!tables.exists(table)) continue;
            parts.add("SELECT " + cols + " FROM lake.main." + table + " WHERE topic = CAST(? AS VARCHAR)");
            params.add(topic);
        }
        return parts.isEmpty() ? null : "(" + String.join(" UNION ALL ", parts) + ")";
    }

    private boolean lakeTableExists(String table) throws SQLException {
        return lakeTableExists(conn, table);
    }

    static boolean lakeTableExists(Connection conn, String table) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM duckdb_tables()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ?")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    static boolean lakeColumnExists(Connection conn, String table, String column) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ? AND column_name = ?")) {
            ps.setString(1, table);
            ps.setString(2, column);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    static String timeRange(Instant from, Instant to, List<Object> params) {
        params.add(micros(from));
        params.add(micros(to));
        return "kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT)) AND kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))";
    }

    /** The segment's rows over columns {@code kafka_timestamp, kafka_partition, kafka_offset}. */
    static String filter(Segment s, List<Object> params) {
        StringBuilder sb = new StringBuilder(timeRange(s.from(), s.to(), params));
        if (s.lower() != null) sb.append(" AND ").append(atOrAfter(s.lower(), params));
        if (s.upper() != null) sb.append(" AND NOT ").append(atOrAfter(s.upper(), params));
        return sb.toString();
    }

    /** Position order: {@code (kafka_timestamp, kafka_partition, kafka_offset) >= p}. */
    static String atOrAfter(Position p, List<Object> params) {
        return compare(p, ">=", params);
    }

    /** Position order: {@code (kafka_timestamp, kafka_partition, kafka_offset) > p}. */
    static String after(Position p, List<Object> params) {
        return compare(p, ">", params);
    }

    private static String compare(Position p, String offsetOp, List<Object> params) {
        String ts = "make_timestamptz(CAST(? AS BIGINT))";
        for (int i = 0; i < 2; i++) params.add(p.micros());
        params.add(p.partition());
        params.add(p.partition());
        params.add(p.offset());
        return "(kafka_timestamp > " + ts + " OR (kafka_timestamp = " + ts + " AND (kafka_partition > CAST(? AS INTEGER)"
                + " OR (kafka_partition = CAST(? AS INTEGER) AND kafka_offset " + offsetOp + " CAST(? AS BIGINT)))))";
    }

    static long micros(Instant i) {
        return Math.addExact(Math.multiplyExact(i.getEpochSecond(), 1_000_000L), i.getNano() / 1_000);
    }

    static String literal(String s) {
        return "'" + s.replace("'", "''") + "'";
    }

    @FunctionalInterface
    interface Rows<T> {
        T read(ResultSet rs) throws SQLException;
    }

    private <T> T query(String sql, List<Object> params, Rows<T> rows) throws SQLException {
        return query(conn, sql, params, rows);
    }

    static <T> T query(Connection conn, String sql, List<Object> params, Rows<T> rows) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            bind(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rows.read(rs);
            }
        }
    }

    private void update(String sql, List<Object> params) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            bind(ps, params);
            ps.execute();
        }
    }

    private static void bind(PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) ps.setObject(i + 1, params.get(i));
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static void dropQuietly(Connection conn, String positions, Iterable<String> stored) {
        List<String> tables = new ArrayList<>();
        tables.add(positions);
        stored.forEach(tables::add);
        for (String t : tables) {
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS temp.main." + t);
            } catch (SQLException e) {
                log.debug("Re-route: dropping temporary table {} failed: {}", t, e.getMessage());
            }
        }
    }
}
