package com.joxette.streams.hints;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.db.DuckLakeManager;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/**
 * The {@code recorded_at} from which on about {@code maxFiles} data files of a table are read, from the file statistics
 * in the embedded catalog, so finding it opens no file. Files are written in recording order, so a bound on
 * {@code recorded_at} skips whole files, while the Kafka times of files overlap.
 */
final class HintsCutoff {

    private static final String META = "__ducklake_metadata_" + DuckLakeManager.CATALOG_NAME + ".";

    private HintsCutoff() {}

    /**
     * The newest {@code recorded_at} in the {@code maxFiles}-th most recently recorded live file that overlaps the window
     * on the Kafka timestamp; null when no more files than that do, or when the statistics can't be read. Files with that
     * same time are read too. A file's range may overlap the window without a message in it, or only with ones recorded before
     * the bound, so what the bound leaves may still be little or nothing.
     */
    static Instant find(StreamQueryExecutor executor, String table, Instant from, Instant to, int maxFiles, Deadline deadline) {
        List<Object> binds = new ArrayList<>();
        binds.add(table.substring(table.lastIndexOf('.') + 1));
        // a file without a statistic is never skipped
        String window = "";
        if (from != null) {
            window += " AND coalesce(sent_to >= ?, true)";
            binds.add(from.atOffset(ZoneOffset.UTC));
        }
        if (to != null) {
            window += " AND coalesce(sent_from <= ?, true)";
            binds.add(to.atOffset(ZoneOffset.UTC));
        }
        binds.add(maxFiles);
        binds.add(maxFiles);
        String sql = """
                WITH files AS (
                    SELECT f.data_file_id,
                           max(TRY_CAST(s.max_value AS TIMESTAMPTZ)) FILTER (c.column_name = 'recorded_at') AS recorded_to,
                           min(TRY_CAST(s.min_value AS TIMESTAMPTZ)) FILTER (c.column_name = 'kafka_timestamp') AS sent_from,
                           max(TRY_CAST(s.max_value AS TIMESTAMPTZ)) FILTER (c.column_name = 'kafka_timestamp') AS sent_to
                    FROM %1$sducklake_table t
                    JOIN %1$sducklake_schema n ON n.schema_id = t.schema_id AND n.end_snapshot IS NULL AND n.schema_name = 'main'
                    JOIN %1$sducklake_column c ON c.table_id = t.table_id AND c.end_snapshot IS NULL
                     AND c.parent_column IS NULL AND c.column_name IN ('recorded_at', 'kafka_timestamp')
                    JOIN %1$sducklake_data_file f ON f.table_id = t.table_id AND f.end_snapshot IS NULL
                    JOIN %1$sducklake_file_column_stats s ON s.data_file_id = f.data_file_id AND s.column_id = c.column_id
                    WHERE t.end_snapshot IS NULL AND t.table_name = ?
                    GROUP BY f.data_file_id
                )
                SELECT recorded_to FROM files WHERE recorded_to IS NOT NULL%2$s
                QUALIFY row_number() OVER (ORDER BY recorded_to DESC, data_file_id) = ? AND count(*) OVER () > ?"""
                .formatted(META, window);
        try {
            return executor.query(new SqlQuery(sql, binds),
                    rs -> rs.next() ? rs.getObject(1, OffsetDateTime.class).toInstant() : null, deadline);
        } catch (UpstreamUnavailableException e) {
            return null;   // logged by the executor; past the deadline the next statement says so
        }
    }
}
