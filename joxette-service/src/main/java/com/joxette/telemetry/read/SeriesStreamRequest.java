package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Parses the repeated {@code series} parameter of the multiplexed metrics stream. Each value
 * is {@code <name>|<tags>|<step>} or {@code <name>|<tags>|<step>|<agg>} (agg is {@code sum}, {@code avg} or
 * {@code max}, default avg; it applies to gauges only): the series name, the {@code k=v,k2=v2} tags (possibly
 * empty) and the step in seconds, e.g. {@code joxette.consumer.lag||10}. The value itself is
 * the series id echoed on every bucket event.
 */
public final class SeriesStreamRequest {

    public static final int MAX_SERIES = 32;

    private SeriesStreamRequest() {}

    /** Distinct values in request order → their keys. 1 to {@value #MAX_SERIES} values. */
    public static Map<String, LiveKey.Series> parse(String[] values) {
        if (values == null || values.length == 0) {
            throw ValidationException.field("series", "at least one value is required (<name>|<tags>|<step>[|<agg>])");
        }
        Map<String, LiveKey.Series> keys = new LinkedHashMap<>();
        for (String raw : values) keys.putIfAbsent(raw, null);
        if (keys.size() > MAX_SERIES) {
            throw ValidationException.field("series", "at most " + MAX_SERIES + " series per stream, got " + keys.size());
        }
        keys.replaceAll((raw, ignored) -> parseKey(raw));
        return keys;
    }

    public static LiveKey.Series parseKey(String raw) {
        String[] parts = raw == null ? new String[0] : raw.split("\\|", -1);
        if (parts.length != 3 && parts.length != 4) {
            throw ValidationException.field("series", "expected <name>|<tags>|<step>[|<agg>]: '" + raw + "'");
        }
        if (parts.length == 4 && parts[3].isBlank()) {
            throw ValidationException.field("series", "agg must be sum, avg or max when given: '" + raw + "'");
        }
        long step;
        try {
            step = Long.parseLong(parts[2]);
        } catch (NumberFormatException e) {
            throw ValidationException.field("series", "step must be whole seconds: '" + raw + "'");
        }
        try {
            return new LiveKey.Series(MetricSeriesQuery.requireName(parts[0]), MetricSeriesQuery.parseTags(parts[1]),
                    MetricSeriesQuery.requireStep(step),
                    parts.length == 4 ? MetricSeriesQuery.SeriesAgg.parse(parts[3]) : MetricSeriesQuery.SeriesAgg.AVG);
        } catch (ValidationException e) {
            throw ValidationException.field("series", e.getMessage() + " in '" + raw + "'");
        }
    }

    public static String encode(LiveKey.Series key) {
        String tags = key.tags().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(e -> e.getKey() + "=" + e.getValue()).collect(Collectors.joining(","));
        String base = key.name() + "|" + tags + "|" + key.stepSeconds();
        return key.agg() == MetricSeriesQuery.SeriesAgg.AVG ? base : base + "|" + key.agg().wire();
    }
}
