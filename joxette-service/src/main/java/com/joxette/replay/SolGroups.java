package com.joxette.replay;

import com.joxette.replay.SolScanPartial.Unit;
import com.sol.engine.SolOperation;
import com.sol.expr.Expr;
import io.swagger.v3.oas.annotations.media.Schema;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Groups the units (split pieces, or whole sequences) of merged {@link SolScanPartial}s by one field: per value how
 * many units, how many of them matched, their median times and the sum and average of a measure field. Pure: another
 * group or measure is another call over the same partials.
 */
public final class SolGroups {

    /** The group "did it match"; no field can have this name, since {@code #} names are hidden. */
    public static final String MATCHED = "#matched";
    static final int MAX_GROUPS = 200;

    private static final String NUMBER = "number";
    private static final String DURATION = "duration";
    private static final String BOOLEAN = "boolean";
    private static final String TEXT = "text";
    /** The largest integer a JSON reader using doubles keeps exactly (2^53 - 1). */
    private static final BigDecimal MAX_SAFE_INTEGER = BigDecimal.valueOf((1L << 53) - 1);

    /** The key of the null group: null can't be a stream or sort key next to real values. */
    private static final Object NULL_KEY = new Object();

    private SolGroups() {}

    /**
     * What the program alone decides.
     *
     * @param hasMatch             the program has a {@code match} or {@code match split}
     * @param pieces               the unit is a split piece: a {@code match split} has no {@code combine} after it
     * @param matchedFilterSkipped {@code unitOps} leaves out a {@code filter MATCHED}
     * @param unitOps              the program to run for the units: without the bare {@code filter MATCHED}s after the
     *                             last match operation when that is a plain {@code match}, so that the sequences they
     *                             remove count as unmatched
     * @param setFields            the sequence fields the program sets, in order
     */
    public record Shape(boolean hasMatch, boolean pieces, boolean matchedFilterSkipped,
                        List<SolOperation> unitOps, List<String> setFields) {

        public Shape {
            unitOps = List.copyOf(unitOps);
            setFields = List.copyOf(setFields);
        }

        public static Shape of(List<SolOperation> ops) {
            int lastMatch = -1;
            boolean pieces = false;
            LinkedHashSet<String> setFields = new LinkedHashSet<>();
            for (int i = 0; i < ops.size(); i++) {
                switch (ops.get(i)) {
                    case SolOperation.MatchOp m -> lastMatch = i;
                    case SolOperation.MatchSplitOp m -> {
                        lastMatch = i;
                        pieces = true;
                    }
                    case SolOperation.CombineOp c -> pieces = false;
                    case SolOperation.SetOp s -> {
                        if (!s.target().contains(".") && !hidden(s.target())) setFields.add(s.target());
                    }
                    case SolOperation.FilterOp f -> { }
                    case SolOperation.ReplaceOp r -> { }
                    case SolOperation.CollapseOp c -> { }
                }
            }
            List<SolOperation> unitOps = new ArrayList<>(ops);
            if (lastMatch >= 0 && ops.get(lastMatch) instanceof SolOperation.MatchOp) {
                unitOps.subList(lastMatch + 1, unitOps.size()).removeIf(Shape::isMatchedFilter);
            }
            return new Shape(lastMatch >= 0, pieces, unitOps.size() < ops.size(), unitOps, List.copyOf(setFields));
        }

        private static boolean isMatchedFilter(SolOperation op) {
            return op instanceof SolOperation.FilterOp f
                    && f.condition() instanceof Expr.TagRef tag && tag.tagName().equals("MATCHED");
        }
    }

    /** {@code kind} is {@code number}, {@code duration}, {@code boolean} or {@code text}. */
    @Schema(name = "SolGroupField")
    public record Field(String name, String kind) {}

    /**
     * One row. {@code value} is a String, Boolean, Long or Double (a duration in milliseconds), or null for units
     * without one; {@code sum} and {@code average} cover the {@code measureCount} units with a finite measure, and are
     * null when there are none (or the sum overflows). The medians cover the units with events, and are null when there
     * are none.
     */
    @Schema(name = "SolGroupRow")
    public record Row(Object value, int units, int matched, Long medianOriginalMs, Long medianReplayedMs,
                      int measureCount, Double sum, Double average) {}

    /**
     * {@code groups} are the {@value #MAX_GROUPS} largest groups; {@code other} covers the units of the
     * {@code otherValues} remaining ones (null when there are none). {@code groupBy} is the one used, null when only
     * {@code all} is given. {@code remaining} counts the scanned entities with an event left after the whole query,
     * the skipped filter included. {@code restored} counts the units that the skipped {@code filter MATCHED} would
     * have removed.
     */
    public record Result(String unit, boolean hasMatch, boolean matchedFilterSkipped, int restored, int scanned, int empty,
                         int remaining,
                         List<Field> fields, String groupBy, String measure, Row all, List<Row> groups,
                         Row other, int otherValues) {}

    /**
     * @param groupBy a field name, {@link #MATCHED}, or null for the default (as is {@link #MATCHED} without
     *                a match operation): the first field the program sets that some unit has and that isn't a
     *                duration, else {@link #MATCHED} with a match operation, else the first such duration, else none
     * @param measure a field name or null
     */
    public static Result of(List<SolScanPartial> partials, Shape shape, String groupBy, String measure) {
        List<Unit> units = partials.stream().flatMap(p -> p.units().stream()).toList();
        Map<String, String> kinds = kindsOf(units);

        String group = groupBy == null || groupBy.equals(MATCHED) && !shape.hasMatch()
                ? defaultGroup(shape, kinds) : groupBy;
        String groupKind = kinds.getOrDefault(group == null ? "" : group, TEXT);
        String measureKind = kinds.getOrDefault(measure == null ? "" : measure, TEXT);

        List<Row> rows = new ArrayList<>();
        Row other = null;
        int otherValues = 0;
        if (group != null) {
            Map<Object, List<Unit>> byKey = new HashMap<>();
            for (Unit u : units) {
                Object key = group.equals(MATCHED) ? (Object) u.matched() : keyOf(u.fields().get(group), groupKind);
                byKey.computeIfAbsent(key, k -> new ArrayList<>()).add(u);
            }
            List<Map.Entry<Object, List<Unit>>> sorted = new ArrayList<>(byKey.entrySet());
            sorted.sort(Comparator.<Map.Entry<Object, List<Unit>>>comparingInt(e -> -e.getValue().size())
                    .thenComparing(Map.Entry::getKey, SolGroups::compareKeys));
            int shown = Math.min(MAX_GROUPS, sorted.size());
            for (var e : sorted.subList(0, shown)) {
                rows.add(row(valueOf(e.getKey()), e.getValue(), measure, measureKind));
            }
            otherValues = sorted.size() - shown;
            if (otherValues > 0) {
                List<Unit> rest = sorted.subList(shown, sorted.size()).stream()
                        .flatMap(e -> e.getValue().stream()).toList();
                other = row(null, rest, measure, measureKind);
            }
        }
        return new Result(shape.pieces() ? "piece" : "sequence", shape.hasMatch(), shape.matchedFilterSkipped(),
                partials.stream().mapToInt(SolScanPartial::restored).sum(),
                partials.stream().mapToInt(SolScanPartial::scanned).sum(),
                partials.stream().mapToInt(SolScanPartial::emptied).sum(),
                partials.stream().mapToInt(SolScanPartial::remaining).sum(),
                fields(kinds, shape.setFields()), group, measure, row(null, units, measure, measureKind),
                List.copyOf(rows), other, otherValues);
    }

    /** True for sequence dims that are never a field: the entity's id and the engine's hidden ones. */
    static boolean hidden(String dim) {
        return dim.equals("entity_id") || dim.startsWith("#");
    }

    /**
     * A set field no unit has (a later {@code combine} can drop it) would give one null group, so it is passed over. A
     * duration differs for almost every unit, so it is only taken when nothing else is left.
     */
    private static String defaultGroup(Shape shape, Map<String, String> kinds) {
        List<String> seen = shape.setFields().stream().filter(kinds::containsKey).toList();
        return seen.stream().filter(f -> !kinds.get(f).equals(DURATION)).findFirst()
                .orElse(shape.hasMatch() ? MATCHED : seen.isEmpty() ? null : seen.getFirst());
    }

    /** Every field some unit has, by name: the one kind of its non-null values, or text when they differ. */
    private static Map<String, String> kindsOf(List<Unit> units) {
        Map<String, String> kinds = new TreeMap<>();
        for (Unit u : units) {
            u.fields().forEach((name, value) -> {
                String kind = value == null ? null : kindOf(value);
                String seen = kinds.putIfAbsent(name, kind);
                if (seen != null && kind != null && !seen.equals(kind)) kinds.put(name, TEXT);
            });
        }
        kinds.replaceAll((name, kind) -> kind == null ? TEXT : kind);
        return kinds;
    }

    private static String kindOf(Object value) {
        return switch (value) {
            case Number n -> NUMBER;
            case Duration d -> DURATION;
            case Boolean b -> BOOLEAN;
            default -> TEXT;
        };
    }

    private static List<Field> fields(Map<String, String> kinds, List<String> setFields) {
        LinkedHashSet<String> names = new LinkedHashSet<>(setFields);
        names.retainAll(kinds.keySet());
        names.addAll(kinds.keySet());
        return names.stream().map(n -> new Field(n, kinds.get(n))).toList();
    }

    /**
     * What makes two values one group: a canonical BigDecimal for finite numbers, milliseconds (Long) for durations,
     * the Boolean itself, and the text for anything else and for every value of a text field.
     */
    private static Object keyOf(Object value, String kind) {
        return switch (value) {
            case null -> NULL_KEY;
            case Number n -> {
                BigDecimal exact = exact(n);
                yield exact == null ? n.toString() : kind.equals(TEXT) ? exact.toPlainString() : exact;
            }
            case Duration d when !kind.equals(TEXT) -> d.toMillis();
            case Boolean b when !kind.equals(TEXT) -> b;
            default -> value.toString();
        };
    }

    /** {@code n} without trailing zeros, so 1 and 1.0 are equal; null for NaN and the infinities. */
    private static BigDecimal exact(Number n) {
        BigDecimal exact = switch (n) {
            case BigDecimal b -> b;
            case BigInteger b -> new BigDecimal(b);
            case Double d -> Double.isFinite(d) ? BigDecimal.valueOf(d) : null;
            case Float f -> Float.isFinite(f) ? new BigDecimal(f.toString()) : null;
            default -> BigDecimal.valueOf(n.longValue());
        };
        return exact == null ? null : exact.stripTrailingZeros();
    }

    /** Numbers and durations by size, false before true, texts by {@code compareTo}; NaN after numbers, null last. */
    private static int compareKeys(Object a, Object b) {
        if (a == NULL_KEY || b == NULL_KEY) return Boolean.compare(a == NULL_KEY, b == NULL_KEY);
        if (a instanceof BigDecimal x && b instanceof BigDecimal y) return x.compareTo(y);
        if (a instanceof Long x && b instanceof Long y) return x.compareTo(y);
        if (a instanceof Boolean x && b instanceof Boolean y) return x.compareTo(y);
        if (a instanceof String x && b instanceof String y) return x.compareTo(y);
        return Boolean.compare(a instanceof String, b instanceof String);
    }

    private static Object valueOf(Object key) {
        if (key == NULL_KEY) return null;
        if (!(key instanceof BigDecimal n)) return key;
        if (n.scale() > 0) return n.doubleValue();
        return n.abs().compareTo(MAX_SAFE_INTEGER) <= 0 ? (Object) n.longValueExact() : n.toPlainString();
    }

    private static Row row(Object value, List<Unit> units, String measure, String measureKind) {
        int measured = 0;
        double sum = 0;
        if (measureKind.equals(NUMBER) || measureKind.equals(DURATION)) {
            for (Unit u : units) {
                double v = switch (u.fields().get(measure)) {
                    case Number n -> n.doubleValue();
                    case Duration d -> d.toMillis();
                    case null, default -> Double.NaN;
                };
                if (!Double.isFinite(v)) continue;
                measured++;
                sum += v;
            }
        }
        boolean hasSum = measured > 0 && Double.isFinite(sum);
        return new Row(value, units.size(), (int) units.stream().filter(Unit::matched).count(),
                median(units.stream().map(Unit::originalMs)), median(units.stream().map(Unit::replayedMs)),
                measured, hasSum ? sum : null, hasSum ? sum / measured : null);
    }

    private static Long median(Stream<Long> ms) {
        List<Long> sorted = ms.filter(Objects::nonNull).sorted().toList();
        return sorted.isEmpty() ? null : SolMatchService.nearestRank(sorted, 0.5);
    }
}
