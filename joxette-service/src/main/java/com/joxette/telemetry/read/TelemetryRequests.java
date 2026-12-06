package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;

import java.time.Instant;
import java.util.regex.Pattern;

/** Request validation for /v1/telemetry; failures are 400 ProblemDetails. */
public final class TelemetryRequests {

    public static final int DEFAULT_TRACE_LIMIT = 100;
    public static final int MAX_TRACE_LIMIT = 1000;
    private static final Pattern TRACE_ID = Pattern.compile("[0-9a-f]{32}");
    private static final Pattern SPAN_NAME = Pattern.compile("[A-Za-z0-9_.\\-]{1,200}");

    private TelemetryRequests() {}

    public static String traceId(String id) {
        if (id == null || !TRACE_ID.matcher(id).matches()) {
            throw ValidationException.field("traceId", "must be 32 lowercase hex characters");
        }
        return id;
    }

    public static void window(Instant from, Instant to) {
        if (from == null) throw ValidationException.field("from", "is required (ISO-8601 instant)");
        if (to == null) throw ValidationException.field("to", "is required (ISO-8601 instant)");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before 'to'");
    }

    public static int limit(Integer limit) {
        if (limit == null) return DEFAULT_TRACE_LIMIT;
        if (limit < 1 || limit > MAX_TRACE_LIMIT) {
            throw ValidationException.field("limit", "must be between 1 and " + MAX_TRACE_LIMIT);
        }
        return limit;
    }

    /** Null or blank means "all names". */
    public static String spanName(String name) {
        if (name == null || name.isBlank()) return null;
        if (!SPAN_NAME.matcher(name).matches()) throw ValidationException.field("name", "must match [A-Za-z0-9_.-]{1,200}");
        return name;
    }
}
