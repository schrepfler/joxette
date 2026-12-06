package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/** A validated stream timeline request. {@code from}/{@code to} are null for follow. */
public record StreamQuery(StreamSource source, StreamDimension lanesBy, StreamDimension colourBy,
                          List<StreamFilter> filters, List<String> pinned, Instant from, Instant to) {

    public StreamQuery {
        filters = List.copyOf(filters);
        pinned = List.copyOf(pinned);
    }

    public static StreamQuery of(String topics, String entity, String lanesBy, String colourBy,
                                 String[] filters, String[] pinned, Instant from, Instant to) {
        if (from == null) throw ValidationException.field("from", "is required");
        if (to == null) throw ValidationException.field("to", "is required");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before to");
        StreamQuery q = build(topics, entity, lanesBy, colourBy, filters, pinned);
        return new StreamQuery(q.source, q.lanesBy, q.colourBy, q.filters, q.pinned, from, to);
    }

    public static StreamQuery forFollow(String topics, String entity, String lanesBy, String colourBy, String[] filters) {
        return build(topics, entity, lanesBy, colourBy, filters, null);
    }

    private static StreamQuery build(String topics, String entity, String lanesBy, String colourBy,
                                     String[] filters, String[] pinned) {
        StreamSource source = StreamSource.parse(topics, entity);
        StreamDimension lanes = lanesBy == null || lanesBy.isBlank()
                ? (source instanceof StreamSource.Topics t && t.topics().size() == 1 ? StreamDimension.PARTITION : StreamDimension.TOPIC)
                : StreamDimension.lane(lanesBy, "lanesBy");
        StreamDimension colour = colourBy == null || colourBy.isBlank() ? null : StreamDimension.lane(colourBy, "colourBy");
        List<StreamFilter> parsed = new ArrayList<>();
        if (filters != null) {
            if (filters.length > StreamLimits.MAX_FILTERS) {
                throw ValidationException.field("filter", "at most " + StreamLimits.MAX_FILTERS + " filters");
            }
            for (String f : filters) parsed.add(StreamFilter.parse(f));
        }
        LinkedHashSet<String> pins = new LinkedHashSet<>();
        if (pinned != null) {
            for (String p : pinned) {
                if (p == null) throw ValidationException.field("pinned", "is required");
                if (p.length() > StreamLimits.MAX_LANE_VALUE_CHARS) {
                    throw ValidationException.field("pinned", "value longer than " + StreamLimits.MAX_LANE_VALUE_CHARS + " characters");
                }
                pins.add(p);
            }
            if (pins.size() > StreamLimits.MAX_PINNED) {
                throw ValidationException.field("pinned", "at most " + StreamLimits.MAX_PINNED + " pinned lanes");
            }
        }
        return new StreamQuery(source, lanes, colour, parsed, new ArrayList<>(pins), null, null);
    }

    /** The filters the server applies. */
    public List<StreamFilter> hideFilters() {
        return filters.stream().filter(f -> f.mode() == StreamFilter.Mode.HIDE).toList();
    }
}
