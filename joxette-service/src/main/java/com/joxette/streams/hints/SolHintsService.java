package com.joxette.streams.hints;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.CatalogBackend;
import com.joxette.management.ConfigRepository;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.hints.SolHints.EventHints;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamLimits;
import com.joxette.timeline.StreamQueryExecutor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.function.ToLongFunction;

/**
 * Field hints for the SOL editor: the newest {@link #PER_EVENT} messages of each of the {@link #MAX_EVENTS} events with
 * the newest messages, read into {@link FieldHintSampler}s.
 *
 * <p>A lake may have any number of files, so at most {@code joxette.sol.hints-max-files} of them are read, the most
 * recently recorded ones ({@link HintsCutoff}); {@link SolHints#recordedFrom} says so. When they hold fewer than
 * {@link #PER_EVENT} messages of the window, all of its files are read after all.
 *
 * <p>The first of the other statements picks the messages on the narrow columns only, one row per Kafka position (the latest recorded
 * copy, as SOL sees it, so copies don't use up the {@link #PER_EVENT}), and joins back for the size of each value. The
 * values are then read in statements of at most {@link #BATCH_BYTES}, since the driver holds a statement's whole result in
 * memory; messages over {@link #MAX_MESSAGE_BYTES} are never read. Everything runs on the hints' own two
 * query threads ({@code solHintsQueryExecutor}) under one deadline, queue wait included. Nothing is cached.
 */
@Service
public class SolHintsService {

    static final int PER_EVENT = 200;
    static final int MAX_EVENTS = 50;
    static final int MAX_MESSAGE_BYTES = 256 * 1024;
    /** Values one statement may return, in bytes; usually everything fits in one. */
    static final long BATCH_BYTES = 32L * 1024 * 1024;

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String KEY_STRUCT =
            "[{\"o\":\"INTEGER\",\"t\":\"VARCHAR\",\"p\":\"INTEGER\",\"k\":\"BIGINT\",\"ts\":\"BIGINT\",\"r\":\"BIGINT\"}]";

    /** A picked message; {@code bytes} null = it has no value. Times in epoch microseconds. */
    private record Pick(int event, String topic, int partition, long offset, long timestamp, long recordedAt, Long bytes) {}

    /** The picks by event, then newest first. */
    private record Picks(List<String> events, boolean cut, List<Pick> messages) {}

    /** A pick as the value statement's parameter: {@code o} is its place in the batch. */
    private record Key(int o, String t, int p, long k, long ts, long r) {}

    private final StreamQueryExecutor executor;
    private final SolIndexFields indexFields;
    private final ConfigRepository config;
    private final Duration timeout;
    private final long batchBytes;
    /** 0 = no limit. */
    private final int maxFiles;

    @Autowired
    public SolHintsService(@Qualifier("solHintsQueryExecutor") StreamQueryExecutor executor, SolIndexFields indexFields,
                           ConfigRepository config, JoxetteProperties properties) {
        this(executor, indexFields, config, StreamLimits.QUERY_TIMEOUT, BATCH_BYTES,
                // the file statistics are read by the embedded catalog's table names
                CatalogBackend.detect(properties.getCatalog().getPath()) == CatalogBackend.EMBEDDED_DUCKDB
                        ? properties.getSol().getHintsMaxFiles() : 0);
    }

    SolHintsService(StreamQueryExecutor executor, SolIndexFields indexFields, ConfigRepository config,
                    Duration timeout, long batchBytes, int maxFiles) {
        this.executor = executor;
        this.indexFields = indexFields;
        this.config = config;
        this.timeout = timeout;
        this.batchBytes = batchBytes;
        this.maxFiles = maxFiles;
    }

    /** The window {@code [from, to]} on the Kafka timestamp is inclusive, as the preview's; either end may be null. */
    public SolHints hints(String entityType, Instant from, Instant to) throws SQLException {
        config.findEntityType(entityType).orElseThrow(() -> ResourceNotFoundException.entityType(entityType));
        String table = StreamSequenceLoader.table(entityType);
        var fields = indexFields.fieldsByTopic(entityType);
        Deadline deadline = Deadline.in(timeout);
        // asked first: the executor logs a failed statement, and a type nothing was recorded for yet is no failure
        if (!exists(table, deadline)) return new SolHints(PER_EVENT, List.of(), false);
        Instant recordedFrom = maxFiles > 0 ? HintsCutoff.find(executor, table, from, to, maxFiles, deadline) : null;
        Picks picks;
        try {
            picks = pick(table, from, to, recordedFrom, deadline);
            if (recordedFrom != null && picks.messages().size() < PER_EVENT) {
                // the newest files are chosen by their time ranges and may hold little or nothing of the window
                Picks all = pickAll(table, from, to, picks.messages().isEmpty(), deadline);
                if (all != null) {
                    picks = all;
                    recordedFrom = null;
                }
            }
        } catch (UpstreamUnavailableException e) {
            // dropped since
            if (StreamSequenceLoader.isMissingTable(e)) return new SolHints(PER_EVENT, List.of(), false);
            throw e;
        }

        FieldHintSampler[] samplers = new FieldHintSampler[picks.events().size()];
        for (int i = 0; i < samplers.length; i++) samplers[i] = new FieldHintSampler(fields);
        List<Pick> toRead = new ArrayList<>();
        for (Pick p : picks.messages()) {
            if (p.bytes() == null) samplers[p.event()].add(p.topic(), null);
            else if (p.bytes() > MAX_MESSAGE_BYTES) samplers[p.event()].skip(p.topic());
            else toRead.add(p);
        }

        EventHints[] done = new EventHints[samplers.length];
        for (int start = 0; start < toRead.size(); ) {
            int end = batchEnd(toRead, start);
            readValues(table, toRead.subList(start, end), samplers, deadline);
            // Events come one after the other: those before the next one to read are complete.
            int next = end < toRead.size() ? toRead.get(end).event() : samplers.length;
            finish(picks, samplers, done, next);
            start = end;
        }
        finish(picks, samplers, done, samplers.length);
        return new SolHints(PER_EVENT, List.of(done), picks.cut(), recordedFrom);
    }

    /** The picks from every file; null when that fails and {@code needed} is false: then the few found so far will do. */
    private Picks pickAll(String table, Instant from, Instant to, boolean needed, Deadline deadline) {
        if (needed) return pick(table, from, to, null, deadline);
        try {
            // leaves time to read the values of the few
            return pick(table, from, to, null, Deadline.in(deadline.remaining().dividedBy(2)));
        } catch (UpstreamUnavailableException e) {
            return null;
        }
    }

    private boolean exists(String table, Deadline deadline) {
        String name = table.substring(table.lastIndexOf('.') + 1);
        return executor.query(new SqlQuery("SELECT 1 FROM duckdb_tables() WHERE database_name = 'lake'"
                + " AND schema_name = 'main' AND table_name = ?", List.of(name)), rs -> rs.next(), deadline);
    }

    private static void finish(Picks picks, FieldHintSampler[] samplers, EventHints[] done, int before) {
        for (int i = 0; i < before; i++) {
            if (done[i] != null) continue;
            done[i] = samplers[i].result(picks.events().get(i));
            samplers[i] = null;
        }
    }

    /** The end of the batch from {@code start}: at least one message, else as many as fit. */
    private int batchEnd(List<Pick> toRead, int start) {
        long bytes = toRead.get(start).bytes();
        int end = start + 1;
        while (end < toRead.size() && bytes + toRead.get(end).bytes() <= batchBytes) {
            bytes += toRead.get(end++).bytes();
        }
        return end;
    }

    private Picks pick(String table, Instant from, Instant to, Instant recordedFrom, Deadline deadline) {
        List<Object> binds = new ArrayList<>();
        String messagesWindow = window("", from, to, recordedFrom, binds);
        String valuesWindow = window("t.", from, to, recordedFrom, binds);   // again on the join, so it prunes files there too
        String sql = """
                WITH messages AS (
                    SELECT topic, kafka_partition, kafka_offset,
                           arg_max(coalesce(message_type, topic), recorded_at) AS event,
                           arg_max(kafka_timestamp, recorded_at) AS ts, max(recorded_at) AS rec
                    FROM %1$s WHERE true%2$s
                    GROUP BY topic, kafka_partition, kafka_offset
                ), newest AS (
                    SELECT *, row_number() OVER (PARTITION BY event
                                                 ORDER BY ts DESC, topic, kafka_partition, kafka_offset) AS place
                    FROM messages QUALIFY place <= %4$d
                ), events AS (
                    SELECT event, row_number() OVER (ORDER BY max(ts) DESC, event) AS event_place, count(*) OVER () AS total
                    FROM newest GROUP BY event
                ), picked AS (
                    SELECT e.event_place, e.total, n.* FROM newest n JOIN events e ON e.event = n.event
                    WHERE e.event_place <= %5$d
                )
                SELECT p.event_place, p.place, p.total, p.event, p.topic, p.kafka_partition, p.kafka_offset,
                       epoch_us(p.ts) AS ts, epoch_us(p.rec) AS rec, octet_length(t.kafka_value) AS bytes
                FROM picked p JOIN %1$s t
                  ON t.topic = p.topic AND t.kafka_partition = p.kafka_partition AND t.kafka_offset = p.kafka_offset
                 AND t.kafka_timestamp = p.ts AND t.recorded_at = p.rec
                WHERE true%3$s
                ORDER BY p.event_place, p.place""".formatted(table, messagesWindow, valuesWindow, PER_EVENT, MAX_EVENTS);
        return executor.query(new SqlQuery(sql, binds), rs -> {
            List<String> events = new ArrayList<>();
            List<Pick> messages = new ArrayList<>();
            boolean cut = false;
            long lastPlace = 0;
            while (rs.next()) {
                boolean newEvent = rs.getLong("event_place") > events.size();
                if (newEvent) {
                    events.add(rs.getString("event"));
                    cut = rs.getLong("total") > MAX_EVENTS;
                } else if (rs.getLong("place") == lastPlace) {
                    continue;   // another copy with the same recorded_at
                }
                lastPlace = rs.getLong("place");
                long bytes = rs.getLong("bytes");
                boolean noValue = rs.wasNull();
                messages.add(new Pick(events.size() - 1, rs.getString("topic"), rs.getInt("kafka_partition"),
                        rs.getLong("kafka_offset"), rs.getLong("ts"), rs.getLong("rec"), noValue ? null : bytes));
            }
            return new Picks(events, cut, messages);
        }, deadline);
    }

    private void readValues(String table, List<Pick> batch, FieldHintSampler[] samplers, Deadline deadline) {
        List<Key> keys = new ArrayList<>(batch.size());
        for (Pick p : batch) {
            keys.add(new Key(keys.size(), p.topic(), p.partition(), p.offset(), p.timestamp(), p.recordedAt()));
        }
        // The constant ranges prune files; the join's own filter only prunes while reading.
        String sql = """
                SELECT k.o, t.kafka_value
                FROM (SELECT unnest(from_json(CAST(? AS JSON), '%s'), recursive := true)) k
                JOIN %s t ON t.topic = k.t AND t.kafka_partition = k.p AND t.kafka_offset = k.k
                 AND t.kafka_timestamp = make_timestamptz(k.ts) AND t.recorded_at = make_timestamptz(k.r)
                WHERE t.kafka_timestamp BETWEEN ? AND ? AND t.recorded_at BETWEEN ? AND ?
                ORDER BY k.o""".formatted(KEY_STRUCT, table);
        LongSummaryStatistics ts = range(batch, Pick::timestamp), rec = range(batch, Pick::recordedAt);
        List<Object> binds = List.of(JSON.writeValueAsString(keys),
                time(ts.getMin()), time(ts.getMax()), time(rec.getMin()), time(rec.getMax()));
        executor.query(new SqlQuery(sql, binds), rs -> {
            int last = -1;
            while (rs.next()) {
                int o = rs.getInt(1);
                if (o == last) continue;   // another copy with the same recorded_at
                last = o;
                Pick p = batch.get(o);
                samplers[p.event()].add(p.topic(), rs.getBytes(2));
            }
            return null;
        }, deadline);
    }

    private static LongSummaryStatistics range(List<Pick> batch, ToLongFunction<Pick> time) {
        return batch.stream().mapToLong(time).summaryStatistics();
    }

    private static OffsetDateTime time(long epochMicros) {
        return Instant.EPOCH.plus(epochMicros, ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);
    }

    private static String window(String alias, Instant from, Instant to, Instant recordedFrom, List<Object> binds) {
        String sql = "";
        if (from != null) {
            sql += " AND " + alias + "kafka_timestamp >= ?";
            binds.add(from.atOffset(ZoneOffset.UTC));
        }
        if (to != null) {
            sql += " AND " + alias + "kafka_timestamp <= ?";
            binds.add(to.atOffset(ZoneOffset.UTC));
        }
        if (recordedFrom != null) {
            sql += " AND " + alias + "recorded_at >= ?";
            binds.add(recordedFrom.atOffset(ZoneOffset.UTC));
        }
        return sql;
    }
}
