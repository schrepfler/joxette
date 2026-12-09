package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * A filter chip, {@code <mode>:<key>:<value>}. {@link Mode#HIDE} drops matching events and {@link Mode#ONLY} keeps only
 * matching ones, both on the server; {@link Mode#DIM} as a {@code filter} is accepted and ignored. Dim chips travel as
 * {@code dim=<key>:<value>} ({@link #parseDim}): they never drop an event, the server only marks the events that miss
 * one ({@code StreamEvent.dimmed}). Only filters on one key are OR-ed, keys are AND-ed, and hide filters apply on top.
 *
 * <p>The value must not be empty: an empty value cannot be told apart from the {@code (none)} lane,
 * so to match NULL dimension values use the value {@code (none)}. A {@code partition} value must be an int; a
 * {@code matcher:<type>} value a matcher id (decimal digits) or {@code (none)}.
 */
public record StreamFilter(Mode mode, StreamDimension key, String value) {

    /** A matcher filter's value: an {@code entity_source_matchers} id. */
    private static final Pattern MATCHER_ID = Pattern.compile("[0-9]{1,19}");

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
        return parseKeyValue(mode, raw.substring(first + 1), raw, "filter", "<dim|hide|only>:<key>:<value>");
    }

    /** A {@code dim} request value, {@code <key>:<value>}: the same keys, values and limits as a filter. */
    public static StreamFilter parseDim(String raw) {
        if (raw == null) throw ValidationException.field("dim", "is required");
        return parseKeyValue(Mode.DIM, raw, raw, "dim", "<key>:<value>");
    }

    private static StreamFilter parseKeyValue(Mode mode, String rest, String raw, String field, String shape) {
        int keyEnd;
        if (rest.startsWith("header:") || rest.startsWith("json:") || rest.startsWith("entity:") || rest.startsWith("matcher:")) {
            int prefix = rest.indexOf(':') + 1;
            keyEnd = rest.indexOf(':', prefix);
        } else {
            keyEnd = rest.indexOf(':');
        }
        if (keyEnd < 0) throw ValidationException.field(field, "must be " + shape + " (got '" + raw + "')");
        StreamDimension key = StreamDimension.filterKey(rest.substring(0, keyEnd), field);
        String value = rest.substring(keyEnd + 1);
        if (value.length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field(field, "value longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        if (value.isEmpty()) {
            throw ValidationException.field(field, "value is empty; use (none) to match NULL values (got '" + raw + "')");
        }
        if (key.kind() == StreamDimension.Kind.PARTITION) {
            try {
                Integer.parseInt(value);
            } catch (NumberFormatException e) {
                throw ValidationException.field(field, "partition value must be an integer (got '" + value + "')");
            }
        }
        if (key.kind() == StreamDimension.Kind.MATCHER && !StreamLimits.NONE.equals(value) && !MATCHER_ID.matcher(value).matches()) {
            throw ValidationException.field(field, "matcher value must be a matcher id or " + StreamLimits.NONE
                    + " (got '" + value + "')");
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
