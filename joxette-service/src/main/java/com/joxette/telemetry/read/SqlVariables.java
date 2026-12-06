package com.joxette.telemetry.read;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Binds query parameters as DuckDB session variables. JDBC {@code ?} placeholders do not
 * survive a query over a Quack-attached catalog ("Values were not provided"), but prepared
 * {@code SET VARIABLE x = ?} statements are local and {@code getvariable('x')} works remotely.
 * Each telemetry query runs on its own duplicated connection, so variables never leak.
 */
public final class SqlVariables {

    static final String PREFIX = "jx_";
    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]{0,40}");
    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC);

    private SqlVariables() {}

    /** SQL expression reading the variable bound as {@code name}. */
    public static String ref(String name) {
        return "getvariable('" + PREFIX + check(name) + "')";
    }

    public static void bind(Connection conn, Map<String, ?> params) throws SQLException {
        for (Map.Entry<String, ?> e : params.entrySet()) {
            String name = check(e.getKey());
            Object value = e.getValue();
            String expr = switch (value) {
                case null -> throw new IllegalArgumentException("Null value for telemetry parameter " + name);
                case Instant ignored -> "CAST(? AS TIMESTAMP)";
                case String ignored -> "CAST(? AS VARCHAR)";
                case Long ignored -> "CAST(? AS BIGINT)";
                case Integer ignored -> "CAST(? AS BIGINT)";
                case Double ignored -> "CAST(? AS DOUBLE)";
                case Boolean ignored -> "CAST(? AS BOOLEAN)";
                default -> throw new IllegalArgumentException(
                        "Unsupported telemetry parameter type for " + name + ": " + value.getClass().getName());
            };
            try (PreparedStatement ps = conn.prepareStatement("SET VARIABLE " + PREFIX + name + " = " + expr)) {
                switch (value) {
                    case Instant i -> ps.setString(1, TIMESTAMP.format(i));
                    case String s -> ps.setString(1, s);
                    case Long l -> ps.setLong(1, l);
                    case Integer i -> ps.setLong(1, i);
                    case Double d -> ps.setDouble(1, d);
                    case Boolean b -> ps.setBoolean(1, b);
                    default -> throw new IllegalStateException("unreachable");
                }
                ps.execute();
            }
        }
    }

    private static String check(String name) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid telemetry parameter name: " + name);
        }
        return name;
    }
}
