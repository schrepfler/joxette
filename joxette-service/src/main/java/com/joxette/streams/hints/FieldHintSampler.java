package com.joxette.streams.hints;

import com.joxette.index.FieldExtractor;
import com.joxette.index.FieldValue;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.ParsedValue;
import com.joxette.management.IdSource;
import com.joxette.sol.EntityRecordAdapter;
import com.joxette.streams.SolFieldPlan;
import com.joxette.streams.hints.SolHints.EventHints;
import com.joxette.streams.hints.SolHints.FieldHint;
import com.joxette.streams.hints.SolHints.ValueCount;
import com.sol.model.Event;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Turns the sampled messages of one event, newest first, into {@link FieldHint}s under the names SOL reads them by
 * ({@link EntityRecordAdapter}). Keeps statistics, never a message. Not thread-safe; one per event.
 *
 * <p>Left out: keys that aren't plain names, and top-level fields SOL hides (built-in ones, and {@code ix_…}, which the
 * preview only ever reads as an index field), each with everything below it.
 */
public final class FieldHintSampler {

    public static final int MAX_FIELDS = 100;
    /** Steps of a name, {@code [0]} included. */
    public static final int MAX_DEPTH = 6;
    public static final int MAX_DISTINCT_FOR_VALUES = 50;
    public static final int MAX_VALUES = 10;
    /** Longer texts are counted by digest and never returned. */
    public static final int MAX_TEXT_CHARS = 128;
    /**
     * Paths counted before the {@link #MAX_FIELDS} most present are picked, the first ones seen: this many top-level ones
     * and this many nested ones, so an object keyed by id can't keep out a top-level field of older messages.
     */
    private static final int MAX_CANDIDATES = 1000;

    private static final Pattern PLAIN_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");
    private static final Pattern ISO_DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}(T.+)?");
    private static final long MAX_SAFE_INTEGER = (1L << 53) - 1;
    private static final BigDecimal MAX_SOL_NUMBER = BigDecimal.valueOf(Long.MAX_VALUE);
    /** Smaller ones print with an exponent, which SOL doesn't read. */
    private static final BigDecimal MIN_SOL_FRACTION = new BigDecimal("0.000001");

    private enum Kind { TEXT, NUMBER, BOOLEAN, LIST, OBJECT, TIME }

    /** Stands for a text too long to return, by its digest. */
    private record TooLong(String digest) {}

    private record Step(String name, JsonNode node, int depth) {}

    private final Map<String, List<IndexedFieldConfig>> indexFields;
    private final Set<String> topics = new TreeSet<>();
    private final Map<String, Stats> payload = new LinkedHashMap<>();
    private final Map<String, Stats> index = new HashMap<>();
    private int topLevelCandidates;
    private int nestedCandidates;
    private int sampled;

    /** @param indexFields topic → its indexed fields */
    public FieldHintSampler(Map<String, List<IndexedFieldConfig>> indexFields) {
        this.indexFields = indexFields;
    }

    /** One message; a null, broken or non-object value counts as sampled and has no fields. */
    public void add(String topic, byte[] value) {
        topics.add(topic);
        sampled++;
        if (value == null) return;
        walk(value);
        addIndexFields(topic, value);
    }

    /** A message of the event that isn't read (too large): not sampled, but its topic's index fields are listed. */
    public void skip(String topic) {
        topics.add(topic);
    }

    private void walk(byte[] value) {
        JsonNode root;
        try {
            root = EntityRecordAdapter.payloadMapper().readTree(value);
        } catch (JacksonException e) {
            return;
        }
        if (root == null || !root.isObject()) return;
        // Breadth first, so a big nested object can't use up the candidates before the top-level fields after it.
        Queue<Step> queue = new ArrayDeque<>();
        queue.add(new Step("", root, 0));
        for (Step s; (s = queue.poll()) != null; ) {
            JsonNode node = s.node();
            int depth = s.depth();
            if (depth > 0) {
                Stats st = payload.get(s.name());
                if (st == null && admit(depth)) payload.put(s.name(), st = new Stats(depth));
                if (st != null) st.add(node);
            }
            if (depth == MAX_DEPTH) continue;
            if (node.isObject()) {
                for (Map.Entry<String, JsonNode> e : node.properties()) {
                    String key = e.getKey();
                    if (!PLAIN_NAME.matcher(key).matches() || depth == 0 && isHidden(key)) continue;
                    queue.add(new Step(depth == 0 ? key : s.name() + "." + key, e.getValue(), depth + 1));
                }
            } else if (node.isArray() && !node.isEmpty()) {
                queue.add(new Step(s.name() + "[0]", node.get(0), depth + 1));
            }
        }
    }

    /** Takes a candidate's place, if one is left at its level. */
    private boolean admit(int depth) {
        return (depth == 1 ? topLevelCandidates++ : nestedCandidates++) < MAX_CANDIDATES;
    }

    private static boolean isHidden(String topLevelKey) {
        return Event.RESERVED_DIMS.contains(topLevelKey) || topLevelKey.startsWith(SolFieldPlan.IX_PREFIX);
    }

    /** The {@code ix_} dims SOL has for this message, from the extractor that defines them. */
    private void addIndexFields(String topic, byte[] value) {
        ParsedValue parsed = null;
        for (IndexedFieldConfig f : indexFields.getOrDefault(topic, List.of())) {
            if (f.source() != IdSource.VALUE) continue;
            if (parsed == null) parsed = new ParsedValue(value);
            FieldValue v = FieldExtractor.extract(f, null, parsed);   // a value field reads nothing of the message
            if (v.skipped() || v.value() == null) continue;
            index.computeIfAbsent(SolFieldPlan.IX_PREFIX + f.name(), n -> new Stats(1)).addIndexed(v.value());
        }
    }

    public EventHints result(String event) {
        List<Named> out = new ArrayList<>(declared());
        payload.entrySet().stream()
                .filter(e -> e.getValue().isField())
                .map(e -> new Named(e.getValue().depth, e.getValue().hint(e.getKey(), e.getValue().kind(), false, sampled)))
                .sorted(MOST_PRESENT)
                .limit(Math.max(0, MAX_FIELDS - out.size()))
                .forEach(out::add);
        return new EventHints(event, sampled,
                out.stream().sorted(MOST_PRESENT).limit(MAX_FIELDS).map(Named::hint).toList());
    }

    private record Named(int depth, FieldHint hint) {}

    private static final Comparator<Named> MOST_PRESENT = Comparator
            .comparingDouble((Named n) -> n.hint().present()).reversed()
            .thenComparingInt(Named::depth).thenComparing(n -> n.hint().name());

    /** The index fields of the event's topics, with their declared kind. */
    private List<Named> declared() {
        Map<String, Set<String>> kinds = new TreeMap<>();
        for (String topic : topics) {
            for (IndexedFieldConfig f : indexFields.getOrDefault(topic, List.of())) {
                kinds.computeIfAbsent(SolFieldPlan.IX_PREFIX + f.name(), n -> new TreeSet<>()).add(declaredKind(f.type()));
            }
        }
        List<Named> out = new ArrayList<>();
        kinds.forEach((name, k) -> out.add(new Named(1, index.getOrDefault(name, new Stats(1))
                .hint(name, k.size() == 1 ? k.iterator().next() : "mixed", true, sampled))));
        return out;
    }

    private static String declaredKind(IndexedFieldType type) {
        return switch (type) {
            case STRING -> "text";
            case LONG, DOUBLE -> "number";
            case BOOLEAN -> "boolean";
            case TIMESTAMP -> "date";
        };
    }

    /** One field. Values are held as String, Boolean, BigDecimal, Double (not finite), Instant or {@link TooLong}. */
    private static final class Stats {
        final int depth;
        private final Set<Kind> kinds = EnumSet.noneOf(Kind.class);
        private final Map<Object, Integer> counts = new HashMap<>();
        private int present;
        private boolean nullSeen;
        private boolean allDates = true;
        private String example;
        private BigDecimal minNumber;
        private BigDecimal maxNumber;
        private Instant minTime;
        private Instant maxTime;
        private String minTimeText;
        private String maxTimeText;

        Stats(int depth) {
            this.depth = depth;
        }

        void add(JsonNode node) {
            present++;
            if (node.isNull()) {
                nullSeen = true;
            } else if (node.isObject()) {
                kinds.add(Kind.OBJECT);
            } else if (node.isArray()) {
                kinds.add(Kind.LIST);
            } else if (node.isString()) {
                text(node.stringValue());
            } else if (node.isBoolean()) {
                bool(node.booleanValue());
            } else if (node.isIntegralNumber()) {
                number(new BigDecimal(node.bigIntegerValue()));
            } else {
                number(node.doubleValue());
            }
        }

        /** A value as {@link FieldExtractor} types it. */
        void addIndexed(Object v) {
            present++;
            switch (v) {
                case String s -> text(s);
                case Boolean b -> bool(b);
                case Long n -> number(BigDecimal.valueOf(n));
                case Double d -> number(d);
                case LocalDateTime t -> {
                    kinds.add(Kind.TIME);
                    Instant at = t.toInstant(ZoneOffset.UTC);
                    time(at, at.toString());
                    count(at);
                }
                default -> throw new IllegalStateException("unexpected index value type " + v.getClass().getSimpleName());
            }
        }

        private void text(String s) {
            kinds.add(Kind.TEXT);
            Instant at = allDates ? isoTime(s) : null;
            if (at == null) allDates = false;
            else time(at, s);
            count(s.length() > MAX_TEXT_CHARS ? tooLong(s) : s);
        }

        private void bool(boolean b) {
            kinds.add(Kind.BOOLEAN);
            count(b);
        }

        private void number(double d) {
            if (Double.isFinite(d)) {
                number(new BigDecimal(d));   // exact, as SOL compares
            } else {
                kinds.add(Kind.NUMBER);
                count(d);
            }
        }

        private void number(BigDecimal exact) {
            kinds.add(Kind.NUMBER);
            if (minNumber == null || exact.compareTo(minNumber) < 0) minNumber = exact;
            if (maxNumber == null || exact.compareTo(maxNumber) > 0) maxNumber = exact;
            count(exact.signum() == 0 ? BigDecimal.ZERO : exact.stripTrailingZeros());
        }

        private void time(Instant at, String text) {
            if (minTime == null || at.isBefore(minTime)) {
                minTime = at;
                minTimeText = text;
            }
            if (maxTime == null || at.isAfter(maxTime)) {
                maxTime = at;
                maxTimeText = text;
            }
        }

        private void count(Object value) {
            counts.merge(value, 1, Integer::sum);
            // Always text, so what a number would read as in a mixed field doesn't matter.
            if (example == null && isWritable(value, false)) example = plain(json(value));
        }

        /** False for what is only ever an object (or null): its fields are listed instead. */
        boolean isField() {
            return !(kinds.equals(EnumSet.of(Kind.OBJECT)) || kinds.isEmpty() && !nullSeen);
        }

        String kind() {
            if (kinds.isEmpty()) return "text";
            if (kinds.size() > 1) return "mixed";
            return switch (kinds.iterator().next()) {
                case TEXT -> allDates ? "date" : "text";
                case NUMBER -> "number";
                case BOOLEAN -> "boolean";
                case LIST -> "list";
                case TIME -> "date";
                case OBJECT -> throw new IllegalStateException("an object is no field");
            };
        }

        FieldHint hint(String name, String kind, boolean indexed, int sampled) {
            boolean few = counts.size() <= MAX_DISTINCT_FOR_VALUES;
            // An index timestamp is a time in SOL and equals no text, so its values would never match.
            List<ValueCount> values = few && !kinds.contains(Kind.TIME) ? values(kinds.size() > 1) : List.of();
            boolean number = kind.equals("number"), date = kind.equals("date");
            return new FieldHint(name, kind, indexed, sampled == 0 ? 0 : (double) present / sampled, counts.size(), values,
                    few && !kinds.contains(Kind.TIME) ? null : example,
                    number ? json(minNumber) : date ? minTimeText : null,
                    number ? json(maxNumber) : date ? maxTimeText : null);
        }

        private List<ValueCount> values(boolean mixed) {
            return counts.entrySet().stream()
                    .filter(e -> isWritable(e.getKey(), mixed))
                    .sorted(Map.Entry.<Object, Integer>comparingByValue().reversed()
                            .thenComparing(Map.Entry::getKey, BY_VALUE))
                    .limit(MAX_VALUES)
                    .map(e -> new ValueCount(json(e.getKey()), e.getValue()))
                    .toList();
        }

        /** Whether SOL can be written with this value (numbers: within a long, without an exponent). */
        private static boolean isWritable(Object value, boolean mixed) {
            if (value instanceof BigDecimal n) {
                BigDecimal abs = n.abs();
                if (abs.compareTo(MAX_SOL_NUMBER) > 0 || n.signum() != 0 && abs.compareTo(MIN_SOL_FRACTION) < 0) return false;
                return !(mixed && json(n) instanceof String);   // it would read as a text there
            }
            return json(value) != null;
        }
    }

    private static final Comparator<Object> BY_VALUE = (a, b) -> {
        if (a instanceof BigDecimal x && b instanceof BigDecimal y) return x.compareTo(y);
        if (a.getClass() == b.getClass()) return a.toString().compareTo(b.toString());
        return a.getClass().getSimpleName().compareTo(b.getClass().getSimpleName());
    };

    /**
     * A counted value as the answer carries it, null when it isn't returned: integers beyond 2^53 - 1 as texts, since
     * JavaScript would round them.
     */
    private static Object json(Object value) {
        return switch (value) {
            case null -> null;
            case TooLong t -> null;
            case Double notFinite -> null;
            case BigDecimal n -> number(n);
            case Instant at -> at.toString();
            default -> value;
        };
    }

    private static Object number(BigDecimal n) {
        if (n.stripTrailingZeros().scale() > 0) return n.doubleValue();
        if (n.abs().compareTo(BigDecimal.valueOf(MAX_SAFE_INTEGER)) <= 0) return n.longValueExact();
        String s = n.toBigIntegerExact().toString();
        return s.length() > MAX_TEXT_CHARS ? null : s;
    }

    /** A value as SOL text would have it: numbers without an exponent. */
    private static String plain(Object json) {
        return json instanceof Double d ? new BigDecimal(d.toString()).stripTrailingZeros().toPlainString() : json.toString();
    }

    /** The moment an ISO date or date-time names (UTC when it has no offset), null for any other text. */
    private static Instant isoTime(String s) {
        if (s.length() > MAX_TEXT_CHARS || !ISO_DATE.matcher(s).matches()) return null;
        try {
            if (s.length() == 10) return LocalDate.parse(s).atStartOfDay(ZoneOffset.UTC).toInstant();
            try {
                return OffsetDateTime.parse(s).toInstant();
            } catch (DateTimeParseException noOffset) {
                return LocalDateTime.parse(s).toInstant(ZoneOffset.UTC);
            }
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static TooLong tooLong(String s) {
        try {
            return new TooLong(HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8))));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
