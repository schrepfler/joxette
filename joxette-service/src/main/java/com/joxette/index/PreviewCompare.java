package com.joxette.index;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.db.DuckLakeManager;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.QueryCancelledException;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Spec 7.8: the entity ids stored for the sample's positions, read from {@code lake.main.entity_<type>} (the rows replay
 * and decode read; never {@code metadata}), bounded by the sample's own timestamp span. No bucket pruning: the stored
 * id is the unknown. A timeout or error never fails the preview: it becomes the status.
 */
final class PreviewCompare {

    static final String OK = "ok";
    static final String TIMEOUT = "timeout";
    static final String UNAVAILABLE = "unavailable";

    /** Ids per position (a list: copies of a message may have been stored with different ids). */
    record Stored(String status, Map<PreviewSampler.Pos, List<String>> ids) {
        Stored {
            Map<PreviewSampler.Pos, List<String>> copy = new HashMap<>();
            ids.forEach((pos, list) -> copy.put(pos, List.copyOf(list)));
            ids = Map.copyOf(copy);
        }

        /** The sample cache's unit for a kept result: per position 64 bytes plus the UTF-8 length of its ids. */
        long estimatedBytes() {
            long n = 0;
            for (List<String> list : ids.values()) {
                n += 64;
                for (String id : list) n += PreviewSampler.SampledMessage.utf8Length(id);
            }
            return n;
        }
    }

    /**
     * A {@code timeout} is kept with the sample only when its lookup started with at least this much of its deadline left:
     * one that started on a nearly spent deadline (the first request's sampling ate it) is retried by the next request.
     */
    static final Duration KEEP_TIMEOUT_FROM = IndexPreviewService.SAMPLING_BUDGET.dividedBy(2);

    private PreviewCompare() {}

    static Stored storedIds(StreamQueryExecutor executor, String type, String topic, List<PreviewSampler.SampledMessage> messages,
                            Deadline d, CancelToken t) {
        if (messages.isEmpty()) return new Stored(OK, Map.of());
        if (!TopicIndexPlan.ENTITY_TYPE.matcher(type).matches()) return new Stored(UNAVAILABLE, Map.of());
        if (d.expired()) return new Stored(TIMEOUT, Map.of());
        try {
            boolean exists = executor.query(new SqlQuery("SELECT count(*) FROM duckdb_tables() WHERE database_name = "
                    + "CAST(? AS VARCHAR) AND schema_name = 'main' AND table_name = CAST(? AS VARCHAR)",
                    List.of(DuckLakeManager.CATALOG_NAME, "entity_" + type)), rs -> rs.next() && rs.getLong(1) > 0, d, t);
            if (!exists) return new Stored(OK, Map.of());
            List<Object> params = new ArrayList<>();
            StringBuilder sql = new StringBuilder("SELECT e.kafka_partition, e.kafka_offset, e.entity_id FROM ")
                    .append(DuckLakeManager.CATALOG_NAME).append(".main.entity_").append(type).append(" e JOIN (VALUES ");
            Set<PreviewSampler.Pos> positions = new LinkedHashSet<>();
            long minMs = Long.MAX_VALUE;
            long maxMs = Long.MIN_VALUE;
            for (PreviewSampler.SampledMessage m : messages) {
                minMs = Math.min(minMs, m.message().timestampMs());
                maxMs = Math.max(maxMs, m.message().timestampMs());
                if (!positions.add(m.pos())) continue;
                if (positions.size() > 1) sql.append(", ");
                sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT))");
                params.add(m.pos().partition());
                params.add(m.pos().offset());
            }
            sql.append(") AS k(p, o) ON e.kafka_partition = k.p AND e.kafka_offset = k.o WHERE e.topic = CAST(? AS VARCHAR)")
                    .append(" AND e.kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))")
                    .append(" AND e.kafka_timestamp <= make_timestamptz(CAST(? AS BIGINT))");
            params.add(topic);
            params.add(minMs * 1000);
            params.add(maxMs * 1000 + 999);
            Map<PreviewSampler.Pos, List<String>> ids = executor.query(new SqlQuery(sql.toString(), params), rs -> {
                Map<PreviewSampler.Pos, Set<String>> out = new HashMap<>();   // ids sorted: a stable answer
                while (rs.next()) {
                    out.computeIfAbsent(new PreviewSampler.Pos(rs.getInt(1), rs.getLong(2)), k -> new TreeSet<>())
                            .add(rs.getString(3));
                }
                Map<PreviewSampler.Pos, List<String>> lists = new HashMap<>();
                out.forEach((pos, set) -> lists.put(pos, List.copyOf(set)));
                return lists;
            }, d, t);
            return new Stored(OK, ids);
        } catch (QueryCancelledException e) {
            throw e;
        } catch (UpstreamUnavailableException e) {
            String m = e.getMessage();
            return new Stored(d.expired() || (m != null && m.contains("timed out")) ? TIMEOUT : UNAVAILABLE, Map.of());
        } catch (RuntimeException e) {   // never fails the preview (nor leaves a sampling's cached entry orphaned)
            return new Stored(UNAVAILABLE, Map.of());
        }
    }
}
