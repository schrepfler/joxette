package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * A validated stream timeline request. {@code from}/{@code to} are null for follow. {@code dims} are the dim chips
 * ({@code dim=<key>:<value>}): they only mark events ({@code StreamEvent.dimmed}), never select them, and only
 * /events and /follow read them. {@code keep} are lane values /density ranks ahead of the other unpinned lanes when they
 * have events (only /density reads them; the browser sends the lanes it shows, so every chunk of a view cuts lanes the
 * same way).
 */
public record StreamQuery(StreamSource source, StreamDimension lanesBy, StreamDimension colourBy,
                          List<StreamFilter> filters, List<String> pinned, Instant from, Instant to, List<StreamFilter> dims,
                          List<String> keep) {

    public StreamQuery {
        filters = List.copyOf(filters);
        pinned = List.copyOf(pinned);
        dims = dims == null ? List.of() : List.copyOf(dims);
        keep = keep == null ? List.of() : List.copyOf(keep);
        if (source != null && !(source instanceof StreamSource.Topics)) {
            requireTopics(lanesBy, "lanesBy");
            requireTopics(colourBy, "colourBy");
            for (StreamFilter f : filters) requireTopics(f.key(), "filter");
            for (StreamFilter f : dims) requireTopics(f.key(), "dim");
        }
    }

    /** Spec 8.8: {@code matcher:<type>} reads the general tables' metadata index, so it needs a topics source. */
    static void requireTopics(StreamDimension d, String field) {
        if (d != null && d.kind() == StreamDimension.Kind.MATCHER) {
            throw ValidationException.field(field, "matcher:<type> needs a topics source (topics=...)");
        }
    }

    /**
     * Entity types of the matcher:&lt;type&gt; lanes, colour, hide/only filters and dim chips, distinct, in order
     * ({@code filter=dim:…} is ignored by the server, so it needs no column).
     */
    public List<String> matcherTypes() {
        List<StreamDimension> all = new ArrayList<>();
        all.add(lanesBy);
        all.add(colourBy);
        for (StreamFilter f : serverFilters()) all.add(f.key());
        for (StreamFilter f : dims) all.add(f.key());
        return all.stream().filter(d -> d != null && d.kind() == StreamDimension.Kind.MATCHER)
                .map(StreamDimension::arg).distinct().toList();
    }

    /** A query without kept lanes. */
    public StreamQuery(StreamSource source, StreamDimension lanesBy, StreamDimension colourBy,
                       List<StreamFilter> filters, List<String> pinned, Instant from, Instant to, List<StreamFilter> dims) {
        this(source, lanesBy, colourBy, filters, pinned, from, to, dims, List.of());
    }

    /** A query without dim chips. */
    public StreamQuery(StreamSource source, StreamDimension lanesBy, StreamDimension colourBy,
                       List<StreamFilter> filters, List<String> pinned, Instant from, Instant to) {
        this(source, lanesBy, colourBy, filters, pinned, from, to, List.of());
    }

    public static StreamQuery of(String topics, String entity, String entityType, String lanesBy, String colourBy,
                                 String[] filters, String[] pinned, Instant from, Instant to) {
        return of(topics, entity, entityType, lanesBy, colourBy, filters, pinned, null, from, to);
    }

    public static StreamQuery of(String topics, String entity, String entityType, String lanesBy, String colourBy,
                                 String[] filters, String[] pinned, String[] dims, Instant from, Instant to) {
        return of(topics, entity, entityType, lanesBy, colourBy, filters, pinned, null, dims, from, to);
    }

    /**
     * A density query with kept lanes: {@code keep} values that have events in the window are ranked ahead of the other
     * unpinned lanes, so every chunk of a view cuts lanes the same way. Same per-value checks as {@code pinned}; distinct
     * pinned and kept values together at most {@link StreamLimits#MAX_LANES}.
     */
    public static StreamQuery of(String topics, String entity, String entityType, String lanesBy, String colourBy,
                                 String[] filters, String[] pinned, String[] keep, String[] dims, Instant from, Instant to) {
        if (from == null) throw ValidationException.field("from", "is required");
        if (to == null) throw ValidationException.field("to", "is required");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before to");
        StreamQuery q = build(topics, entity, entityType, lanesBy, colourBy, filters, pinned, keep, dims);
        return new StreamQuery(q.source, q.lanesBy, q.colourBy, q.filters, q.pinned, from, to, q.dims, q.keep);
    }

    public static StreamQuery forFollow(String topics, String entity, String entityType, String lanesBy, String colourBy,
                                        String[] filters) {
        return forFollow(topics, entity, entityType, lanesBy, colourBy, filters, null);
    }

    public static StreamQuery forFollow(String topics, String entity, String entityType, String lanesBy, String colourBy,
                                        String[] filters, String[] dims) {
        return build(topics, entity, entityType, lanesBy, colourBy, filters, null, null, dims);
    }

    private static StreamQuery build(String topics, String entity, String entityType, String lanesBy, String colourBy,
                                     String[] filters, String[] pinned, String[] keep, String[] dims) {
        StreamSource source = StreamSource.parse(topics, entity, entityType);
        StreamDimension lanes = lanesBy == null || lanesBy.isBlank()
                ? switch (source) {
                    case StreamSource.EntityType t -> new StreamDimension(StreamDimension.Kind.ENTITY, t.type());
                    case StreamSource.Topics t when t.topics().size() == 1 -> StreamDimension.PARTITION;
                    default -> StreamDimension.TOPIC;
                }
                : StreamDimension.lane(lanesBy, "lanesBy");
        StreamDimension colour = colourBy == null || colourBy.isBlank() ? null : StreamDimension.lane(colourBy, "colourBy");
        if (lanes.kind() == StreamDimension.Kind.ENTITY && colour != null && colour.kind() == StreamDimension.Kind.ENTITY
                && !lanes.arg().equals(colour.arg())) {
            throw ValidationException.field("colourBy", "must use the same entity type as lanesBy ('" + lanes.arg() + "')");
        }
        List<StreamFilter> parsed = new ArrayList<>();
        if (filters != null) {
            if (filters.length > StreamLimits.MAX_FILTERS) {
                throw ValidationException.field("filter", "at most " + StreamLimits.MAX_FILTERS + " filters");
            }
            for (String f : filters) parsed.add(StreamFilter.parse(f));
        }
        List<StreamFilter> dimChips = new ArrayList<>();
        if (dims != null) {
            if (dims.length > StreamLimits.MAX_FILTERS) {
                throw ValidationException.field("dim", "at most " + StreamLimits.MAX_FILTERS + " dim chips");
            }
            for (String d : dims) dimChips.add(StreamFilter.parseDim(d));
        }
        LinkedHashSet<String> pins = laneValues(pinned, "pinned");
        if (pins.size() > StreamLimits.MAX_PINNED) {
            throw ValidationException.field("pinned", "at most " + StreamLimits.MAX_PINNED + " pinned lanes");
        }
        LinkedHashSet<String> kept = laneValues(keep, "keep");
        LinkedHashSet<String> both = new LinkedHashSet<>(pins);
        both.addAll(kept);
        if (both.size() > StreamLimits.MAX_LANES) {
            throw ValidationException.field("keep", "at most " + StreamLimits.MAX_LANES + " pinned and kept lanes together");
        }
        return new StreamQuery(source, lanes, colour, parsed, new ArrayList<>(pins), null, null, dimChips, new ArrayList<>(kept));
    }

    /** Distinct lane values in order, each non-null and at most {@link StreamLimits#MAX_LANE_VALUE_CHARS} long. */
    private static LinkedHashSet<String> laneValues(String[] values, String field) {
        LinkedHashSet<String> out = new LinkedHashSet<>();
        if (values == null) return out;
        for (String v : values) {
            if (v == null) throw ValidationException.field(field, "is required");
            if (v.length() > StreamLimits.MAX_LANE_VALUE_CHARS) {
                throw ValidationException.field(field, "value longer than " + StreamLimits.MAX_LANE_VALUE_CHARS + " characters");
            }
            out.add(v);
        }
        return out;
    }

    /** The entity type of an entity lanes or colour dimension (they agree), or null. */
    public String entityDimensionType() {
        if (lanesBy.kind() == StreamDimension.Kind.ENTITY) return lanesBy.arg();
        if (colourBy != null && colourBy.kind() == StreamDimension.Kind.ENTITY) return colourBy.arg();
        return null;
    }

    /** Entity types named by hide and only filters, distinct, in order. */
    public List<String> entityFilterTypes() {
        return serverFilters().stream().map(StreamFilter::key)
                .filter(k -> k.kind() == StreamDimension.Kind.ENTITY).map(StreamDimension::arg).distinct().toList();
    }

    /** The filters the server applies: hide and only, in request order ({@code dim} is the browser's). */
    public List<StreamFilter> serverFilters() {
        return filters.stream().filter(f -> f.mode() != StreamFilter.Mode.DIM).toList();
    }
}
