package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * A validated series request, with {@code from} floored and {@code to} ceiled to multiples
 * of the step since the epoch. Limits fail with 400 instead of being clamped, so the UI's
 * chunk cache keys (series, step, chunkStart) always match what it gets back.
 */
public record MetricSeriesQuery(String name, Map<String, String> tags, Instant from, Instant to, long stepSeconds,
                                SeriesAgg agg) {

    /** How a gauge combines several matching series within a bucket. Counters and histograms ignore it. */
    public enum SeriesAgg {
        SUM, AVG, MAX;

        /** Null or blank → AVG; anything but sum, avg or max (case-insensitive) is a 400. */
        public static SeriesAgg parse(String raw) {
            if (raw == null || raw.isBlank()) return AVG;
            return switch (raw.trim().toLowerCase(java.util.Locale.ROOT)) {
                case "sum" -> SUM;
                case "avg" -> AVG;
                case "max" -> MAX;
                default -> throw ValidationException.field("agg", "must be one of sum, avg, max: '" + raw + "'");
            };
        }

        public String wire() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    public static final long MIN_STEP_SECONDS = 10;
    public static final long MAX_STEP_SECONDS = 86_400;
    public static final int MAX_POINTS = 2000;
    public static final String INSTANCE_TAG = "instance";

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_.\\-]{1,200}");
    private static final Pattern TAG_KEY = Pattern.compile("[A-Za-z0-9_.\\-]{1,64}");
    private static final Pattern TAG_VALUE = Pattern.compile("[^,=|]{1,256}");

    public MetricSeriesQuery {
        tags = Collections.unmodifiableMap(new TreeMap<>(tags));
        if (agg == null) agg = SeriesAgg.AVG;
    }

    public MetricSeriesQuery(String name, Map<String, String> tags, Instant from, Instant to, long stepSeconds) {
        this(name, tags, from, to, stepSeconds, SeriesAgg.AVG);
    }

    public static MetricSeriesQuery of(String name, String tags, Instant from, Instant to, Long step) {
        return of(name, tags, from, to, step, null);
    }

    public static MetricSeriesQuery of(String name, String tags, Instant from, Instant to, Long step, String agg) {
        SeriesAgg a = SeriesAgg.parse(agg);
        String n = requireName(name);
        Map<String, String> t = parseTags(tags);
        long s = requireStep(step);
        if (from == null) throw ValidationException.field("from", "is required (ISO-8601 instant)");
        if (to == null) throw ValidationException.field("to", "is required (ISO-8601 instant)");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before 'to'");
        Instant alignedFrom;
        Instant alignedTo;
        long points;
        try {
            alignedFrom = floor(from, s);
            alignedTo = ceil(to, s);
            points = Duration.between(alignedFrom, alignedTo).toSeconds() / s;
        } catch (DateTimeException | ArithmeticException e) {
            throw ValidationException.field("from", "range is out of bounds");
        }
        if (points > MAX_POINTS) {
            throw ValidationException.field("step", "range/step gives " + points + " points; the maximum is "
                    + MAX_POINTS + " — use a larger step or a shorter range");
        }
        return new MetricSeriesQuery(n, t, alignedFrom, alignedTo, s, a);
    }

    public static String requireName(String name) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw ValidationException.field("name", "must match [A-Za-z0-9_.-]{1,200}");
        }
        return name;
    }

    public static long requireStep(Long step) {
        if (step == null) throw ValidationException.field("step", "is required (seconds)");
        if (step < MIN_STEP_SECONDS) throw ValidationException.field("step", "must be at least 10 seconds");
        if (step > MAX_STEP_SECONDS) throw ValidationException.field("step", "must be at most 86400 seconds");
        return step;
    }

    /** {@code key=value,key2=value2} → sorted map. Blank → empty. */
    public static Map<String, String> parseTags(String raw) {
        TreeMap<String, String> tags = new TreeMap<>();
        if (raw == null || raw.isBlank()) return tags;
        for (String pair : raw.split(",", -1)) {
            int eq = pair.indexOf('=');
            if (eq <= 0 || eq == pair.length() - 1) {
                throw ValidationException.field("tags", "expected key=value pairs separated by commas: '" + pair + "'");
            }
            String key = pair.substring(0, eq);
            String value = pair.substring(eq + 1);
            if (!TAG_KEY.matcher(key).matches() || !TAG_VALUE.matcher(value).matches()) {
                throw ValidationException.field("tags", "invalid tag '" + pair + "'");
            }
            if (tags.put(key, value) != null) throw ValidationException.field("tags", "duplicate key '" + key + "'");
        }
        return tags;
    }

    public static Instant floor(Instant t, long stepSeconds) {
        return Instant.ofEpochSecond(Math.floorDiv(t.getEpochSecond(), stepSeconds) * stepSeconds);
    }

    public static Instant ceil(Instant t, long stepSeconds) {
        Instant f = floor(t, stepSeconds);
        return f.equals(t) ? t : f.plusSeconds(stepSeconds);
    }
}
