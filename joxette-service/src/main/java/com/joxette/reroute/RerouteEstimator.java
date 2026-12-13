package com.joxette.reroute;

import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Counts the messages a re-route job would read, over the planner's source relation. An {@code entity_only} topic
 * counts the distinct {@code (kafka_timestamp, kafka_partition, kafka_offset)} positions across its entity tables (one
 * message lands in several); a general/both topic is a plain {@code count(*)} of the window, so at-least-once duplicates
 * count (an estimate). Runs through a small own {@link StreamQueryExecutor} (2 slots, 10 s including the queue wait,
 * {@code http_timeout} set, 503 on timeout): a per-query {@code duplicate()} of {@code rerouteDuckDbConnection}, never
 * the shared connection.
 */
@Component
public class RerouteEstimator {

    static final Duration TIMEOUT = Duration.ofSeconds(10);
    static final int MAX_CONCURRENT = 2;

    private final StreamQueryExecutor executor;
    private final Duration timeout;

    @Autowired
    public RerouteEstimator(@Qualifier("rerouteDuckDbConnection") Connection rerouteConn) {
        this(rerouteConn, TIMEOUT);
    }

    RerouteEstimator(Connection rerouteConn, Duration timeout) {
        this.timeout = timeout;
        this.executor = new StreamQueryExecutor(rerouteConn, timeout, MAX_CONCURRENT);
    }

    @PreDestroy
    void close() {
        executor.close();
    }

    /** {@code from}/{@code to} null means the whole source; 0 when no source table exists. */
    long count(String topic, boolean entityOnly, List<String> entityTypes, Instant from, Instant to) throws SQLException {
        Deadline deadline = Deadline.in(timeout);
        CancelToken token = new CancelToken();
        Set<String> tables = executor.query(new SqlQuery("SELECT table_name FROM duckdb_tables()"
                + " WHERE database_name = 'lake' AND schema_name = 'main'", List.of()), rs -> {
            Set<String> out = new HashSet<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        }, deadline, token);
        List<Object> params = new ArrayList<>();
        String rel = ReroutePlanner.relation(tables::contains, topic, entityOnly, entityTypes, params);
        if (rel == null) return 0;
        String where = from == null ? "" : " WHERE " + ReroutePlanner.timeRange(from, to, params);
        String sql = entityOnly
                ? "SELECT count(*) FROM (SELECT 1 FROM " + rel + " s" + where
                        + " GROUP BY kafka_timestamp, kafka_partition, kafka_offset)"
                : "SELECT count(*) FROM " + rel + " s" + where;
        return executor.query(new SqlQuery(sql, params), rs -> rs.next() ? rs.getLong(1) : 0L, deadline, token);
    }
}
