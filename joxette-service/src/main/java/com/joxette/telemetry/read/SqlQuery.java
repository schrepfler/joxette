package com.joxette.telemetry.read;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * A read-only telemetry query. Parameters are bound as DuckDB variables by
 * {@link SqlVariables} and referenced in {@code sql} through {@link SqlVariables#ref}.
 * Quack refuses READ_ONLY attachments, so read-only is enforced here.
 */
public record SqlQuery(String sql, Map<String, Object> params) {

    public SqlQuery {
        String head = sql.stripLeading().toUpperCase(Locale.ROOT);
        if (!head.startsWith("SELECT") && !head.startsWith("WITH")) {
            throw new IllegalArgumentException("Telemetry queries must be SELECT or WITH: " + sql);
        }
        params = Collections.unmodifiableMap(new LinkedHashMap<>(params));
    }
}
