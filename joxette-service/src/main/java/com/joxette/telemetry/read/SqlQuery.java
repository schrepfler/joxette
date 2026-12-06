package com.joxette.telemetry.read;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * A read-only telemetry query. Parameters are bound as DuckDB variables by
 * {@link SqlVariables} and referenced in {@code sql} through {@link SqlVariables#ref}.
 * Quack refuses READ_ONLY attachments, so read-only is enforced here.
 */
public record SqlQuery(String sql, Map<String, Object> params) {

    private static final Pattern READ_ONLY_HEAD =
            Pattern.compile("^(SELECT|WITH)(?![A-Za-z0-9_$])", Pattern.CASE_INSENSITIVE);

    public SqlQuery {
        if (!READ_ONLY_HEAD.matcher(sql.stripLeading()).find() || sql.indexOf(';') >= 0) {
            throw new IllegalArgumentException("Telemetry queries must be a single SELECT or WITH statement: " + sql);
        }
        params = Collections.unmodifiableMap(new LinkedHashMap<>(params));
    }
}
