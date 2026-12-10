package com.joxette.index;

import com.joxette.db.DuckLakeManager;
import com.joxette.db.SchemaManager;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.TopicReplayService;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import com.joxette.timeline.StreamSql;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;
import java.util.function.IntConsumer;
import java.util.regex.Pattern;

/**
 * Spec 7.2 sampling for the index preview, on the stream timeline's pool (never the shared connection). A sample keeps
 * one row per (topic, kafka_partition, kafka_offset), the newest-recorded copy, without a window function over the
 * window: {@code newest} reads a narrow top-N of {@code sample × 1.1} rows with up to {@link #MAX_TOP_UPS} top-ups;
 * {@code even} counts the window's rows and reads its narrow columns in (timestamp, partition, offset, recorded_at DESC)
 * order, keeping every k-th row (copies of a position are adjacent, so the kept row is replaced by its position's first,
 * newest-recorded copy) and doubling k until the kept values fit the byte cap.
 *
 * <p>The narrow queries never touch {@code kafka_value}: reading a value's length reads the value, which on Parquet
 * means every value the scan passes. Values are read only by the payload fetch, by (partition, offset, recorded_at),
 * in batches of {@link #FETCH_BATCH} chosen rows, each bounded by its rows' timestamp range; the byte cap is applied
 * while fetching. {@code newest} stops fetching at the cap. {@code even} fetches only rows still in the sample: when
 * the values read so far pass the cap it doubles k at once and later batches skip the rows that left. Doubling only
 * when the values read so far already pass the cap never overshoots, so the result is the same as computing the
 * lengths of every kept row first. Every statement of one sample shares the caller's deadline.
 */
final class PreviewSampler {

    static final double OVERREAD = 1.1;
    static final int MAX_TOP_UPS = 3;
    /** Most rows per payload query; each query is bounded by its own rows' timestamp and recorded_at ranges. */
    static final int FETCH_BATCH = 500;
    /**
     * Rows of the first payload query. The driver materialises a statement's values natively, so later queries are
     * sized from the average value read so far to about what the cap still allows (see {@link #nextBatch}).
     */
    static final int FIRST_BATCH = 32;
    private static final Pattern PART_NAME = Pattern.compile("^(general|entity)_[a-z0-9_]+$");
    private static final Logger log = LoggerFactory.getLogger(PreviewSampler.class);

    /** Test seams, run on the calling thread between the statements of one sample. */
    static final class Hooks {
        volatile Runnable afterEvenCount = () -> {};
        volatile Runnable beforeFetch = () -> {};
        volatile IntConsumer fetchBatch = n -> {};
    }

    final Hooks hooks = new Hooks();

    /** One table a sample reads: a general table, or an entity table filtered to the topic ({@code storedIn} = its type). */
    record Part(String name, boolean filterTopic, boolean generalRow, String storedIn) {
        Part {
            // the name is spliced into SQL as an identifier: only a cassette table name gets through
            if (name == null || !PART_NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("not a cassette table name: " + name);
            }
        }

        String table() {
            return DuckLakeManager.CATALOG_NAME + ".main." + name;
        }
    }

    /** What a sample reads: {@code general} (the topic's general table) or {@code entity} (entity tables, spec 7.2). */
    record Source(String kind, String topic, List<Part> parts) {

        static Source general(String topic) {
            return new Source("general", topic, List.of(new Part("general_" + SchemaManager.normalize(topic), false, true, null)));
        }

        /**
         * An entity_only topic: the rows with {@code topic = ?} of every type it feeds (copies across types count once).
         * A type's table is {@code entity_<normalize(type)>}, as {@link SchemaManager} creates it (bootstrap type names
         * are not validated); {@code storedIn} stays the configured name. Types are taken in name order, one part per
         * table (the first name wins); a name that maps to no table name is skipped.
         */
        static Source entity(String topic, List<String> types) {
            List<Part> parts = new ArrayList<>();
            Set<String> tables = new HashSet<>();
            for (String type : new TreeSet<>(types)) {
                String table = "entity_" + SchemaManager.normalize(type);
                if (!PART_NAME.matcher(table).matches()) {
                    log.debug("Index preview: entity type '{}' maps to no table name, not sampled", type);
                } else if (tables.add(table)) {
                    parts.add(new Part(table, true, false, type));
                }
            }
            return new Source("entity", topic, List.copyOf(parts));
        }

        /**
         * Whether {@code even} spreads over positions rather than rows: in entity tables a position has a copy per type
         * it was routed to, and a row-based step would keep a position with c copies about c times as often.
         */
        boolean evenByPosition() {
            return kind.equals("entity");
        }

        /**
         * Most rows per payload statement. Entity tables are sorted by entity_id: once compacted, the timestamp bounds
         * prune nothing and every statement re-reads the month(s) it touches, so batches may grow to a whole sample
         * (still sized by bytes, so the values materialised stay about the cap).
         */
        int maxFetchRows() {
            return kind.equals("entity") ? IndexPreviewService.MAX_SAMPLE : FETCH_BATCH;
        }

        Source withParts(List<Part> kept) {
            return new Source(kind, topic, kept);
        }

        /** Every part as one relation; table names come from validated names, {@code stored_in} and the topic are bound. */
        String relation(boolean payload, List<Object> params) {
            StringJoiner union = new StringJoiner(" UNION ALL ", "(", ")");
            for (Part p : parts) {
                String columns = payload
                        ? "kafka_timestamp, kafka_partition, kafka_offset, recorded_at, " + StreamSql.KEY_TEXT + " AS key_text, "
                          + "kafka_value, headers, " + (p.generalRow() ? "message_type" : "CAST(NULL AS VARCHAR)")
                          + " AS stored_message_type"
                        : "kafka_timestamp, kafka_partition, kafka_offset, recorded_at";
                StringBuilder sb = new StringBuilder("SELECT ").append(columns)
                        .append(", CAST(? AS VARCHAR) AS stored_in FROM ").append(p.table());
                params.add(p.storedIn());
                if (p.filterTopic()) {
                    sb.append(" WHERE topic = CAST(? AS VARCHAR)");
                    params.add(topic);
                }
                union.add(sb);
            }
            return union.toString();
        }
    }

    record Pos(int partition, long offset) {}

    /** A row's position and copy, without its value. */
    record Narrow(int partition, long offset, long tsMicros, long recMicros, String storedIn) {
        Pos pos() {
            return new Pos(partition, offset);
        }
    }

    /** A sampled (recorded) or supplied ({@code recorded = false}) message with what is stored about it. */
    record SampledMessage(KafkaMessage message, String storedMessageType, String storedIn, boolean recorded) {
        /** Value and header value bytes plus the UTF-8 length of the key and header keys (the sample cache's unit). */
        long bytes() {
            long n = message.value() == null ? 0 : message.value().length;
            n += utf8Length(message.key());
            for (KafkaMessage.Header h : message.headers()) n += utf8Length(h.key()) + (h.value() == null ? 0 : h.value().length);
            return n;
        }

        /** Without encoding: 1 byte per char below U+0080, 2 below U+0800, 4 per surrogate pair, else 3. */
        static long utf8Length(String s) {
            if (s == null) return 0;
            long n = 0;
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                if (c < 0x80) n += 1;
                else if (c < 0x800) n += 2;
                else if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
                    n += 4;
                    i++;
                } else n += 3;
            }
            return n;
        }

        Pos pos() {
            return new Pos(message.partition(), message.offset());
        }
    }

    record Sample(List<SampledMessage> messages, boolean bytesTruncated, Long windowTotal, String sampledFrom, Instant sampledAt) {}

    private record Kept(long index, Narrow row) {}

    /** Receives fetched messages in the order of the batch's rows ({@code index} into the batch); false stops the fetch. */
    @FunctionalInterface
    private interface Sink {
        boolean accept(int index, SampledMessage m);
    }

    /** The cap's running state while values are fetched. */
    private static final class Budget {
        long bytes;          // values held (newest) or held at the current step (even)
        long count;
        long step;
        boolean truncated;
        long fetchedBytes;   // every value read, for the average that sizes the next query
        long fetchedRows;
    }

    /** The next payload query's rows: about what the cap still allows at the average value read so far, plus one. */
    static int nextBatch(long cap, Budget b, int maxRows) {
        if (b.fetchedRows == 0) return FIRST_BATCH;
        long avg = Math.max(1, b.fetchedBytes / b.fetchedRows);
        long n = Math.max(0, cap - b.bytes) / avg + 1;
        return (int) Math.max(1, Math.min(maxRows, n));
    }

    private static void checkSample(int sample) {
        if (sample < 1 || sample > IndexPreviewService.MAX_SAMPLE) {
            throw new IllegalArgumentException("sample must be between 1 and " + IndexPreviewService.MAX_SAMPLE + ", was " + sample);
        }
    }

    private final StreamQueryExecutor executor;
    private final long maxBytes;
    private final Clock clock;

    PreviewSampler(StreamQueryExecutor executor, long maxBytes, Clock clock) {
        this.executor = executor;
        this.maxBytes = maxBytes;
        this.clock = clock;
    }

    /** The newest {@code sample} positions (of the window when {@code from}/{@code to} are set), newest first. */
    Sample newest(Source source, Instant from, Instant to, int sample, Deadline d, CancelToken t) {
        checkSample(sample);
        Instant at = clock.instant();
        Source src = existing(source, d, t);
        if (src.parts().isEmpty()) return new Sample(List.of(), false, null, source.kind(), at);
        int batch = (int) Math.ceil(sample * OVERREAD);
        LinkedHashMap<Pos, Narrow> kept = new LinkedHashMap<>();
        Long boundary = null;
        int atBoundary = 0;
        for (int round = 0; round <= MAX_TOP_UPS; round++) {
            List<Narrow> rows = executor.query(newestNarrow(src, from, to, boundary, batch, atBoundary),
                    PreviewSampler::narrowRows, d, t);
            for (Narrow r : rows) kept.merge(r.pos(), r, (a, b) -> b.recMicros() > a.recMicros() ? b : a);
            if (rows.size() < batch || kept.size() >= sample) break;
            // Pages are read at different snapshots. A row recorded between two pages with a kafka_timestamp at or
            // after the boundary (a backdated producer timestamp) shifts the OFFSET: a row may then be read twice
            // (merged by position) or skipped. Rare, and a preview sample tolerates it.
            long last = rows.getLast().tsMicros();
            if (boundary != null && last == boundary) {
                atBoundary += rows.size();   // the whole page sat on the boundary timestamp
            } else {
                boundary = last;
                atBoundary = (int) rows.stream().filter(r -> r.tsMicros() == last).count();
            }
        }
        List<Narrow> candidates = kept.values().stream().limit(sample).toList();
        List<SampledMessage> out = new ArrayList<>();
        Budget budget = new Budget();
        hooks.beforeFetch.run();
        int start = 0;
        while (start < candidates.size()) {
            int base = start;
            int n = Math.min(candidates.size() - start, nextBatch(maxBytes, budget, src.maxFetchRows()));
            start += n;
            boolean more = fetchBatch(src, candidates.subList(base, base + n), d, t, (i, m) -> {
                long len = valueBytes(m);
                budget.fetchedBytes += len;
                budget.fetchedRows++;
                if (!out.isEmpty() && budget.bytes + len > maxBytes) {
                    budget.truncated = true;   // newest first: the sample is a prefix within the cap
                    return false;
                }
                out.add(m);
                budget.bytes += len;
                if (budget.bytes > maxBytes) {   // a single value larger than the cap is taken alone
                    budget.truncated = base + i < candidates.size() - 1;   // truncated only when a candidate was dropped
                    return false;
                }
                return true;
            });
            if (!more) break;
        }
        return new Sample(List.copyOf(out), budget.truncated, null, source.kind(), at);
    }

    /** About {@code sample} positions spread evenly over [from, to), oldest first; {@code windowTotal} = the window's rows. */
    Sample even(Source source, Instant from, Instant to, int sample, Deadline d, CancelToken t) {
        checkSample(sample);
        Instant at = clock.instant();
        Source src = existing(source, d, t);
        if (src.parts().isEmpty()) return new Sample(List.of(), false, 0L, source.kind(), at);
        boolean byPosition = src.evenByPosition();
        long[] counts = executor.query(evenCount(src, from, to),
                rs -> rs.next() ? new long[]{rs.getLong(1), byPosition ? rs.getLong(2) : rs.getLong(1)} : new long[2], d, t);
        long total = counts[0];
        if (total == 0) return new Sample(List.of(), false, 0L, source.kind(), at);
        final long k = Math.max(1, (counts[1] + sample - 1) / sample);   // over rows, or positions for entity sources
        hooks.afterEvenCount.run();
        List<Kept> kept = executor.query(evenNarrow(src, from, to), rs -> {
            List<Kept> out = new ArrayList<>();
            long index = 0;   // of the row, or of the position (entity sources)
            Narrow first = null;
            // The count and this query see different snapshots: rows recorded in between would keep more than
            // sample rows. They are mostly at the newest end, so stop at sample.
            while (out.size() < sample && rs.next()) {
                Narrow r = narrow(rs);
                boolean newPosition = first == null || !first.pos().equals(r.pos());
                if (newPosition) first = r;   // newest-recorded copy comes first (then the lowest type name)
                if (byPosition) {
                    // copies of a position are adjacent: count each position once
                    if (!newPosition) continue;
                    if (index % k == 0) out.add(new Kept(index, first));
                    index++;
                    continue;
                }
                if (index % k == 0 && (out.isEmpty() || !out.getLast().row().pos().equals(first.pos()))) {
                    out.add(new Kept(index, first));
                }
                index++;
            }
            return out;
        }, d, t);
        SampledMessage[] held = new SampledMessage[kept.size()];
        long[] lengths = new long[kept.size()];
        Budget budget = new Budget();
        budget.step = k;
        hooks.beforeFetch.run();
        int cursor = 0;
        while (cursor < kept.size()) {
            int n = nextBatch(maxBytes, budget, src.maxFetchRows());   // from the bytes held at the current step
            List<Integer> batch = new ArrayList<>(n);   // indexes into kept, still in the sample
            while (cursor < kept.size() && batch.size() < n) {
                if (kept.get(cursor).index() % budget.step == 0) batch.add(cursor);
                cursor++;
            }
            if (batch.isEmpty()) break;
            fetchBatch(src, batch.stream().map(j -> kept.get(j).row()).toList(), d, t, (i, m) -> {
                int j = batch.get(i);
                if (kept.get(j).index() % budget.step != 0) return true;   // left the sample while this batch was read
                held[j] = m;
                lengths[j] = valueBytes(m);
                budget.fetchedBytes += lengths[j];
                budget.fetchedRows++;
                budget.bytes += lengths[j];
                budget.count++;
                // multiples of 2k are a subset of the multiples of k: the sample thins evenly. A single value larger
                // than the cap is taken alone.
                while (budget.count > 1 && budget.bytes > maxBytes) {
                    budget.step *= 2;
                    budget.bytes = 0;
                    budget.count = 0;
                    for (int x = 0; x < held.length; x++) {
                        if (held[x] == null) continue;
                        if (kept.get(x).index() % budget.step == 0) {
                            budget.bytes += lengths[x];
                            budget.count++;
                        } else {
                            held[x] = null;
                        }
                    }
                }
                return true;
            });
        }
        List<SampledMessage> out = new ArrayList<>();
        for (SampledMessage m : held) if (m != null) out.add(m);
        return new Sample(List.copyOf(out), budget.step > k, total, source.kind(), at);
    }

    private static long valueBytes(SampledMessage m) {
        return m.message().value() == null ? 0 : m.message().value().length;
    }

    /** The source's parts whose tables exist; none when nothing was recorded yet. */
    Source existing(Source src, Deadline d, CancelToken t) {
        if (src.parts().isEmpty()) return src;
        List<Object> params = new ArrayList<>();
        StringJoiner in = new StringJoiner(", ");
        for (Part p : src.parts()) {
            in.add("CAST(? AS VARCHAR)");
            params.add(p.name());
        }
        List<Object> all = new ArrayList<>();
        all.add(DuckLakeManager.CATALOG_NAME);
        all.addAll(params);
        Set<String> found = executor.query(new SqlQuery("SELECT table_name FROM duckdb_tables() WHERE database_name = "
                + "CAST(? AS VARCHAR) AND schema_name = 'main' AND table_name IN (" + in + ")", all), rs -> {
            Set<String> out = new HashSet<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        }, d, t);
        return src.withParts(src.parts().stream().filter(p -> found.contains(p.name())).toList());
    }

    /**
     * The narrow newest-first page. LIMIT/OFFSET are inlined integers computed here (never request text): DuckDB plans a
     * TOP_N only for a constant limit, and a parameterised one would sort the whole topic.
     */
    static SqlQuery newestNarrow(Source src, Instant from, Instant to, Long boundaryMicros, int limit, int offset) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, "
                + "epoch_us(recorded_at) AS rec_us, stored_in FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        if (boundaryMicros != null) {
            sql.append(" AND kafka_timestamp <= make_timestamptz(CAST(? AS BIGINT))");
            params.add(boundaryMicros);
        }
        sql.append(" ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset, recorded_at DESC, stored_in LIMIT ")
                .append(Math.max(1, limit)).append(" OFFSET ").append(Math.max(0, offset));
        return new SqlQuery(sql.toString(), params);
    }

    /** The window's rows; for entity sources also its distinct positions (second column). */
    static SqlQuery evenCount(Source src, Instant from, Instant to) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder(src.evenByPosition()
                ? "SELECT count(*), count(DISTINCT (kafka_partition, kafka_offset)) FROM " : "SELECT count(*) FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        return new SqlQuery(sql.toString(), params);
    }

    static SqlQuery evenNarrow(Source src, Instant from, Instant to) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, "
                + "epoch_us(recorded_at) AS rec_us, stored_in FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        sql.append(" ORDER BY kafka_timestamp, kafka_partition, kafka_offset, recorded_at DESC, stored_in");
        return new SqlQuery(sql.toString(), params);
    }

    private static void window(StringBuilder sql, List<Object> params, Instant from, Instant to) {
        if (from != null) {
            sql.append(" AND kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))");
            params.add(StreamSql.micros(from));
        }
        if (to != null) {
            sql.append(" AND kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))");
            params.add(StreamSql.micros(to));
        }
    }

    private static List<Narrow> narrowRows(ResultSet rs) throws SQLException {
        List<Narrow> out = new ArrayList<>();
        while (rs.next()) out.add(narrow(rs));
        return out;
    }

    private static Narrow narrow(ResultSet rs) throws SQLException {
        return new Narrow(rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), rs.getLong("ts_us"), rs.getLong("rec_us"),
                rs.getString("stored_in"));
    }

    /**
     * Reads the values of {@code batch} and hands them to {@code sink} in batch order; false when the sink stopped. The
     * rows' own kafka_timestamp and recorded_at ranges bound the scan (row groups, inlined rows and recorded_at day
     * partitions outside them are skipped); the join on (partition, offset, recorded_at, stored_in) picks the exact copy.
     */
    private boolean fetchBatch(Source src, List<Narrow> batch, Deadline d, CancelToken t, Sink sink) {
        hooks.fetchBatch.accept(batch.size());
        return executor.query(fetchQuery(src, batch), rs -> {
            int last = -1;
            while (rs.next()) {
                int i = rs.getInt("i");
                if (i == last) continue;   // identical copies of one row in the chosen copy's table
                last = i;
                List<KafkaMessage.Header> headers = new ArrayList<>();
                // stored header values are text (base64 when the original bytes weren't UTF-8)
                for (CassetteRecord.Header h : TopicReplayService.mapHeaders(rs.getObject("headers"))) {
                    headers.add(new KafkaMessage.Header(h.key(),
                            h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
                }
                SampledMessage m = new SampledMessage(new KafkaMessage(src.topic(), rs.getInt("kafka_partition"),
                        rs.getLong("kafka_offset"), rs.getLong("ts_ms"), rs.getString("key_text"), rs.getBytes("kafka_value"),
                        headers), rs.getString("stored_message_type"), rs.getString("stored_in"), true);
                if (!sink.accept(i, m)) return false;
            }
            return true;
        }, d, t);
    }

    /**
     * The payload query of one batch, rows in batch order ({@code i}); every value bound. Only the parts holding the
     * batch's chosen copies are read: an entity table is sorted by entity_id, so once compacted its files span a month
     * and the timestamp bounds prune nothing there; every other copy's table would be read in full for nothing.
     */
    static SqlQuery fetchQuery(Source src, List<Narrow> batch) {
        Set<String> chosen = new HashSet<>();
        for (Narrow r : batch) chosen.add(r.storedIn());   // null for a general part
        Source holding = src.withParts(src.parts().stream().filter(p -> chosen.contains(p.storedIn())).toList());
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT s.kafka_partition, s.kafka_offset, epoch_ms(s.kafka_timestamp) AS ts_ms, "
                + "s.key_text, s.kafka_value, s.headers, s.stored_message_type, s.stored_in, k.i FROM ")
                .append(holding.relation(true, params)).append(" s JOIN (VALUES ");
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        long recMin = Long.MAX_VALUE;
        long recMax = Long.MIN_VALUE;
        for (int i = 0; i < batch.size(); i++) {
            Narrow r = batch.get(i);
            if (i > 0) sql.append(", ");
            sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT), CAST(? AS BIGINT), CAST(? AS INTEGER), CAST(? AS VARCHAR))");
            params.add(r.partition());
            params.add(r.offset());
            params.add(r.recMicros());
            params.add(i);
            params.add(r.storedIn());
            min = Math.min(min, r.tsMicros());
            max = Math.max(max, r.tsMicros());
            recMin = Math.min(recMin, r.recMicros());
            recMax = Math.max(recMax, r.recMicros());
        }
        sql.append(") AS k(p, o, r, i, s) ON s.kafka_partition = k.p AND s.kafka_offset = k.o AND epoch_us(s.recorded_at) = k.r")
                .append(" AND s.stored_in IS NOT DISTINCT FROM k.s")
                .append(" WHERE s.kafka_timestamp BETWEEN make_timestamptz(CAST(? AS BIGINT)) AND make_timestamptz(CAST(? AS BIGINT))")
                .append(" AND s.recorded_at BETWEEN make_timestamptz(CAST(? AS BIGINT)) AND make_timestamptz(CAST(? AS BIGINT))")
                .append(" ORDER BY k.i");
        params.add(min);
        params.add(max);
        params.add(recMin);
        params.add(recMax);
        return new SqlQuery(sql.toString(), params);
    }
}
