package com.joxette.timeline;

import java.time.Duration;
import java.util.regex.Pattern;

/** The spec's limits for the stream timeline API. */
public final class StreamLimits {

    public static final int MAX_TOPICS = 20;
    public static final int MAX_LANES = 50;
    public static final int MAX_BUCKETS = 2000;
    public static final int MAX_EVENTS_PER_PAGE = 2000;
    public static final int MAX_PINNED = 50;
    public static final int MAX_FILTERS = 20;
    public static final int PREVIEW_CHARS = 256;
    public static final int MAX_VALUE_CHARS = 1024;
    public static final int MAX_LANE_VALUE_CHARS = 512;
    public static final int MAX_ENTITY_ID_CHARS = 512;
    public static final int MAX_CONCURRENT_QUERIES = 8;
    /** Slots in the separate pool for one-record lookups, so they never queue behind density and events queries. */
    public static final int MAX_CONCURRENT_LOOKUPS = 2;
    public static final int DEFAULT_FIELDS_SAMPLE = 2000;
    public static final int MAX_FIELDS_SAMPLE = 5000;
    /** Values larger than this are not walked by /fields (they still count as sampled rows). */
    public static final int MAX_FIELDS_VALUE_BYTES = 256 * 1024;
    public static final int DEFAULT_VALUES = 50;
    public static final int MAX_VALUES = 200;
    /** /header-keys: keys returned by default and at most, and the longest search text. */
    public static final int DEFAULT_HEADER_KEYS = 20;
    public static final int MAX_HEADER_KEYS = 50;
    public static final int MAX_HEADER_KEY_QUERY_CHARS = 128;
    /** /header-keys without a search reads the newest rows of the window, as /fields does. */
    public static final int HEADER_KEYS_SAMPLE = DEFAULT_FIELDS_SAMPLE;
    /** /header-keys: the cap on a key's distinct values, its sample values and their longest length. */
    public static final int MAX_HEADER_DISTINCT = 1000;
    public static final int HEADER_SAMPLE_VALUES = 5;
    public static final int MAX_HEADER_SAMPLE_VALUE_CHARS = 128;
    public static final Duration QUERY_TIMEOUT = Duration.ofSeconds(10);

    /** The lane (and colour) value of a NULL dimension value. Shared with the UI. */
    public static final String NONE = "(none)";

    /** Kafka's legal topic characters; "." and ".." are forbidden. */
    public static final Pattern TOPIC = Pattern.compile("(?!\\.{1,2}$)[A-Za-z0-9._-]{1,249}");
    /** Entity types usable in a dimension; they name tables (lake.main.entity_<type>), so the pattern is strict. */
    public static final Pattern ENTITY_TYPE = Pattern.compile("[a-z][a-z0-9_]{0,63}");
    /** Header keys we accept in a dimension; no ':' so filter parsing is unambiguous. */
    public static final Pattern HEADER_KEY = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    /** One object key usable as a {@code .name} step in {@link #JSON_PATH}. */
    public static final Pattern SEGMENT = Pattern.compile("[A-Za-z_][A-Za-z0-9_-]{0,63}");
    /** A JSONPath subset: $ followed by .name and [index] steps only. */
    public static final Pattern JSON_PATH = Pattern.compile("\\$(\\." + SEGMENT.pattern() + "|\\[[0-9]{1,4}\\]){1,16}");

    private StreamLimits() {}
}
