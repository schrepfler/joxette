package com.joxette.reroute;

import com.joxette.db.DuckDbSession;
import org.duckdb.DuckDBConnection;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Counts the positions a re-route job would read: the same source relation and the same distinct
 * {@code (kafka_timestamp, kafka_partition, kafka_offset)} positions as {@link ReroutePlanner}. Each call runs on its
 * own {@code duplicate()} of {@code rerouteDuckDbConnection}, synchronized on itself, never on the shared connection.
 */
@Component
public class RerouteEstimator {

    private final Connection rerouteConn;

    public RerouteEstimator(@Qualifier("rerouteDuckDbConnection") Connection rerouteConn) {
        this.rerouteConn = rerouteConn;
    }

    /** {@code from}/{@code to} null means the whole source; 0 when no source table exists. */
    long count(String topic, boolean entityOnly, List<String> entityTypes, Instant from, Instant to) throws SQLException {
        try (Connection conn = ((DuckDBConnection) rerouteConn).duplicate()) {
            synchronized (conn) {
                try {
                    List<Object> params = new ArrayList<>();
                    String rel = ReroutePlanner.relation(conn, topic, entityOnly, entityTypes, params);
                    if (rel == null) return 0;
                    String where = from == null ? "" : " WHERE " + ReroutePlanner.timeRange(from, to, params);
                    String sql = "SELECT count(*) FROM (SELECT 1 FROM " + rel + " s" + where
                            + " GROUP BY kafka_timestamp, kafka_partition, kafka_offset)";
                    try (PreparedStatement ps = conn.prepareStatement(sql)) {
                        for (int i = 0; i < params.size(); i++) ps.setObject(i + 1, params.get(i));
                        try (ResultSet rs = ps.executeQuery()) {
                            return rs.next() ? rs.getLong(1) : 0;
                        }
                    }
                } catch (SQLException | RuntimeException e) {
                    DuckDbSession.rollbackQuietly(conn, "reroute estimate");
                    throw e;
                }
            }
        }
    }
}
