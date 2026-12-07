package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A filter chip, {@code <mode>:<key>:<value>}. {@link Mode#HIDE} drops matching events and {@link Mode#ONLY} keeps only
 * matching ones, both on the server; {@link Mode#DIM} is accepted and left to the browser. Only filters on one key are
 * OR-ed, keys are AND-ed, and hide filters apply on top.
 *
 * <p>The value must not be empty: an empty value cannot be told apart from the {@code (none)} lane,
 * so to match NULL dimension values use the value {@code (none)}. A {@code partition} value must be an int.
 */
public record StreamFilter(Mode mode, StreamDimension key, String value) {

    public enum Mode { DIM, HIDE, ONLY }

    public static StreamFilter parse(String raw) {
        if (raw == null) throw ValidationException.field("filter", "is required");
        int first = raw.indexOf(':');
        if (first < 0) throw ValidationException.field("filter", "must be <dim|hide|only>:<key>:<value> (got '" + raw + "')");
        Mode mode = switch (raw.substring(0, first)) {
            case "dim" -> Mode.DIM;
            case "hide" -> Mode.HIDE;
            case "only" -> Mode.ONLY;
            default -> throw ValidationException.field("filter", "mode must be dim, hide or only (got '" + raw + "')");
        };
        String rest = raw.substring(first + 1);
        int keyEnd;
        if (rest.startsWith("header:") || rest.startsWith("json:") || rest.startsWith("entity:")) {
            int prefix = rest.indexOf(':') + 1;
            keyEnd = rest.indexOf(':', prefix);
        } else {
            keyEnd = rest.indexOf(':');
        }
        if (keyEnd < 0) throw ValidationException.field("filter", "must be <dim|hide|only>:<key>:<value> (got '" + raw + "')");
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

    /** The only filters grouped by key, keys in first-seen order: a key's values are OR-ed, keys are AND-ed. */
    public static Map<StreamDimension, List<String>> onlyByKey(List<StreamFilter> filters) {
        Map<StreamDimension, List<String>> out = new LinkedHashMap<>();
        for (StreamFilter f : filters) {
            if (f.mode() == Mode.ONLY) out.computeIfAbsent(f.key(), k -> new ArrayList<>()).add(f.value());
        }
        return out;
    }
}
