package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

/**
 * A filter chip, {@code <mode>:<key>:<value>}. Only {@link Mode#HIDE} is applied on the server.
 *
 * <p>The value must not be empty: an empty value cannot be told apart from the {@code (none)} lane,
 * so to match NULL dimension values use the value {@code (none)}. A {@code partition} value must be an int.
 */
public record StreamFilter(Mode mode, StreamDimension key, String value) {

    public enum Mode { DIM, HIDE }

    public static StreamFilter parse(String raw) {
        if (raw == null) throw ValidationException.field("filter", "is required");
        int first = raw.indexOf(':');
        if (first < 0) throw ValidationException.field("filter", "must be <dim|hide>:<key>:<value> (got '" + raw + "')");
        Mode mode = switch (raw.substring(0, first)) {
            case "dim" -> Mode.DIM;
            case "hide" -> Mode.HIDE;
            default -> throw ValidationException.field("filter", "mode must be dim or hide (got '" + raw + "')");
        };
        String rest = raw.substring(first + 1);
        int keyEnd;
        if (rest.startsWith("header:") || rest.startsWith("json:") || rest.startsWith("entity:")) {
            int prefix = rest.indexOf(':') + 1;
            keyEnd = rest.indexOf(':', prefix);
        } else {
            keyEnd = rest.indexOf(':');
        }
        if (keyEnd < 0) throw ValidationException.field("filter", "must be <dim|hide>:<key>:<value> (got '" + raw + "')");
        StreamDimension key = StreamDimension.filterKey(rest.substring(0, keyEnd), "filter");
        String value = rest.substring(keyEnd + 1);
        if (value.length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field("filter", "value longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        if (value.isEmpty()) {
            throw ValidationException.field("filter", "value is empty; use (none) to match NULL values (got '" + raw + "')");
        }
        if (key.kind() == StreamDimension.Kind.PARTITION) {
            try {
                Integer.parseInt(value);
            } catch (NumberFormatException e) {
                throw ValidationException.field("filter", "partition value must be an integer (got '" + value + "')");
            }
        }
        return new StreamFilter(mode, key, value);
    }
}
