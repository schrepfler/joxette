package com.joxette.telemetry.read;

/** Runs a read-only telemetry query. Every failure surfaces as {@code UpstreamUnavailableException}. */
public interface TelemetryQueryExecutor {
    <T> T query(SqlQuery query, ResultSetMapper<T> mapper);
}
