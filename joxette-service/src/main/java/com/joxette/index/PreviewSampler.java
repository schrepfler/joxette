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
    /** Rows per payload query; each query is bounded by its own rows' timestamp range. */
    static final int FETCH_BATCH = 500;

    /** One table a sample reads: a general table, or an entity table filtered to the topic ({@code storedIn} = its type). */
    record Part(String name, boolean filterTopic, boolean generalRow, String storedIn) {
        String table() {
            return DuckLakeManager.CATALOG_NAME + ".main." + name;
        }
    }

    /** What a sample reads: {@code general} (the topic's general table) or {@code entity} (entity tables, spec 7.2). */
    record Source(String kind, String topic, List<Part> parts) {

        static Source general(String topic) {
            return new Source("general", topic, List.of(new Part("general_" + SchemaManager.normalize(topic), false, true, null)));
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
        long bytes() {
            long n = message.value() == null ? 0 : message.value().length;
            if (message.key() != null) n += message.key().length();
            for (KafkaMessage.Header h : message.headers()) n += h.key().length() + (h.value() == null ? 0 : h.value().length);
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
        long bytes;
        long count;
        long step;
        boolean truncated;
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
        for (int start = 0; start < candidates.size(); start += FETCH_BATCH) {
            int base = start;
            boolean more = fetchBatch(src, candidates.subList(start, Math.min(candidates.size(), start + FETCH_BATCH)), d, t, (i, m) -> {
                long len = valueBytes(m);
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
        Instant at = clock.instant();
        Source src = existing(source, d, t);
        if (src.parts().isEmpty()) return new Sample(List.of(), false, 0L, source.kind(), at);
        long total = executor.query(evenCount(src, from, to), rs -> rs.next() ? rs.getLong(1) : 0L, d, t);
        if (total == 0) return new Sample(List.of(), false, 0L, source.kind(), at);
        final long k = Math.max(1, (total + sample - 1) / sample);
        List<Kept> kept = executor.query(evenNarrow(src, from, to), rs -> {
            List<Kept> out = new ArrayList<>();
            long index = 0;
            Narrow first = null;
            while (rs.next()) {
                Narrow r = narrow(rs);
                if (first == null || !first.pos().equals(r.pos())) first = r;   // newest-recorded copy comes first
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
        int cursor = 0;
        while (cursor < kept.size()) {
            List<Integer> batch = new ArrayList<>(FETCH_BATCH);   // indexes into kept, still in the sample
            while (cursor < kept.size() && batch.size() < FETCH_BATCH) {
                if (kept.get(cursor).index() % budget.step == 0) batch.add(cursor);
                cursor++;
            }
            if (batch.isEmpty()) break;
            fetchBatch(src, batch.stream().map(j -> kept.get(j).row()).toList(), d, t, (i, m) -> {
                int j = batch.get(i);
                if (kept.get(j).index() % budget.step != 0) return true;   // left the sample while this batch was read
                held[j] = m;
                lengths[j] = valueBytes(m);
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
        sql.append(" ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset, recorded_at DESC LIMIT ")
                .append(Math.max(1, limit)).append(" OFFSET ").append(Math.max(0, offset));
        return new SqlQuery(sql.toString(), params);
    }

    static SqlQuery evenCount(Source src, Instant from, Instant to) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT count(*) FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        return new SqlQuery(sql.toString(), params);
    }

    static SqlQuery evenNarrow(Source src, Instant from, Instant to) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, "
                + "epoch_us(recorded_at) AS rec_us, stored_in FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        sql.append(" ORDER BY kafka_timestamp, kafka_partition, kafka_offset, recorded_at DESC");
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
     * rows' own timestamp range bounds the scan (row groups and inlined rows outside it are skipped); the join on
     * (partition, offset, recorded_at) picks the exact copies.
     */
    private boolean fetchBatch(Source src, List<Narrow> batch, Deadline d, CancelToken t, Sink sink) {
        return executor.query(fetchQuery(src, batch), rs -> {
            int last = -1;
            while (rs.next()) {
                int i = rs.getInt("i");
                if (i == last) continue;   // identical copies, or one copy per entity table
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

    /** The payload query of one batch, rows in batch order ({@code i}); every value bound. */
    static SqlQuery fetchQuery(Source src, List<Narrow> batch) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT s.kafka_partition, s.kafka_offset, epoch_ms(s.kafka_timestamp) AS ts_ms, "
                + "s.key_text, s.kafka_value, s.headers, s.stored_message_type, s.stored_in, k.i FROM ")
                .append(src.relation(true, params)).append(" s JOIN (VALUES ");
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (int i = 0; i < batch.size(); i++) {
            Narrow r = batch.get(i);
            if (i > 0) sql.append(", ");
            sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT), CAST(? AS BIGINT), CAST(? AS INTEGER))");
            params.add(r.partition());
            params.add(r.offset());
            params.add(r.recMicros());
            params.add(i);
            min = Math.min(min, r.tsMicros());
            max = Math.max(max, r.tsMicros());
        }
        sql.append(") AS k(p, o, r, i) ON s.kafka_partition = k.p AND s.kafka_offset = k.o AND epoch_us(s.recorded_at) = k.r")
                .append(" WHERE s.kafka_timestamp BETWEEN make_timestamptz(CAST(? AS BIGINT)) AND make_timestamptz(CAST(? AS BIGINT))")
                .append(" ORDER BY k.i");
        params.add(min);
        params.add(max);
        return new SqlQuery(sql.toString(), params);
    }
}
