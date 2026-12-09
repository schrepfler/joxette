package com.joxette.index;

import com.joxette.recording.CassetteBatchWriter;
import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.EventValues;
import tools.jackson.databind.JsonNode;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Extracts one indexed field with the semantics the timeline reads (spec 5.5): value paths like
 * {@code json_extract_string}, headers like {@code headers_get} over the stored text, the key as {@code KEY_TEXT}.
 * A value that would not read back exactly as the decode path's text carries a {@link FieldIssue} and is listed in
 * {@code skipped}: coercions, JSON floats and out-of-{@code BIGINT} integers under a {@code string} field (DuckDB prints
 * those its own way), sub-microsecond or out-of-range timestamps.
 */
public final class FieldExtractor {

    /** Same cap as the timeline's filter values ({@code StreamLimits.MAX_VALUE_CHARS}, UTF-16 units). */
    public static final int MAX_STRING_CHARS = 1024;
    public static final DateTimeFormatter TIMESTAMP_TEXT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");

    private static final Pattern LONG_TEXT = Pattern.compile("-?[0-9]{1,19}");
    private static final Pattern DOUBLE_TEXT = Pattern.compile("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?");
    /** Years whose {@link #TIMESTAMP_TEXT} form is four digits and that DuckDB's TIMESTAMP reads back unchanged. */
    private static final int MIN_YEAR = 1;
    private static final int MAX_YEAR = 9999;

    private FieldExtractor() {}

    public static FieldValue extract(IndexedFieldConfig field, KafkaMessage message, ParsedValue parsed) {
        return switch (field.source()) {
            case KEY -> keyText(message.key(), field.type());
            case HEADER -> fromText(firstHeader(message.headers(), field.expression()), field.type());
            case VALUE -> fromValue(parsed, field.expression(), field.type());
        };
    }

    /**
     * The writer stores the key's UTF-8 bytes ({@code CassetteBatchWriter.keyBytes}), which {@code KEY_TEXT} decodes
     * back to the key, backslashes and non-ASCII text included. Only a key with an unpaired surrogate has no UTF-8
     * form (its bytes hold {@code ?} instead): kept, but skipped. Keys deserialized from Kafka never have one.
     */
    private static FieldValue keyText(String key, IndexedFieldType type) {
        FieldValue v = fromText(key, type);
        return key != null && !v.skipped() && hasUnpairedSurrogate(key) ? FieldValue.issue(v.value(), FieldIssue.COERCED) : v;
    }

    private static boolean hasUnpairedSurrogate(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
                i++;
            } else if (Character.isSurrogate(c)) {
                return true;
            }
        }
        return false;
    }

    private static String firstHeader(List<KafkaMessage.Header> headers, String key) {
        if (headers == null || key == null) return null;
        for (KafkaMessage.Header h : headers) {
            if (key.equals(h.key())) return CassetteBatchWriter.decodeHeaderValue(h.value());
        }
        return null;
    }

    private static FieldValue fromValue(ParsedValue parsed, String path, IndexedFieldType type) {
        return switch (parsed.state()) {
            case ABSENT -> FieldValue.absent();
            // Jackson and DuckDB disagree on validity at the edges (NaN, trailing commas, very long numbers, deep
            // nesting are DuckDB-only), so NULL is not known to be faithful: skipped, readers use the decode path.
            case INVALID -> FieldValue.issue(null, FieldIssue.INVALID);
            case DUPLICATE_KEY -> FieldValue.issue(null, FieldIssue.DUPLICATE_KEY);
            case OK -> {
                JsonNode node = walk(parsed.tree(), EventValues.steps(path));
                yield node == null || node.isNull() || node.isMissingNode() ? FieldValue.absent() : coerce(node, type);
            }
        };
    }

    private static JsonNode walk(JsonNode node, List<Object> steps) {
        JsonNode current = node;
        for (Object step : steps) {
            if (current == null) return null;
            if (step instanceof Integer index) {
                current = current.isArray() && index < current.size() ? current.get(index) : null;
            } else {
                current = current.isObject() ? current.get((String) step) : null;
            }
        }
        return current;
    }

    private static FieldValue coerce(JsonNode node, IndexedFieldType type) {
        if (node.isContainer()) return FieldValue.issue(null, FieldIssue.NON_SCALAR);
        return switch (type) {
            case STRING -> {
                if (node.isString()) yield text(node.stringValue());
                if (node.isBoolean()) yield FieldValue.ok(Boolean.toString(node.booleanValue()));
                // json_extract_string prints in-range integers canonically (-0 -> 0), as Long.toString does
                if (node.isIntegralNumber() && node.canConvertToLong()) yield FieldValue.ok(Long.toString(node.longValue()));
                if (node.isNumber()) yield FieldValue.issue(node.asString(), FieldIssue.COERCED);
                yield FieldValue.issue(null, FieldIssue.INVALID);
            }
            case LONG -> {
                if (node.isIntegralNumber()) {
                    yield node.canConvertToLong() ? FieldValue.ok(node.longValue()) : FieldValue.issue(null, FieldIssue.INVALID);
                }
                yield node.isString() ? longFromText(node.stringValue()) : FieldValue.issue(null, FieldIssue.INVALID);
            }
            case DOUBLE -> {
                if (node.isNumber()) {
                    double d = node.doubleValue();
                    yield Double.isFinite(d) ? FieldValue.ok(d) : FieldValue.issue(null, FieldIssue.INVALID);
                }
                yield node.isString() ? doubleFromText(node.stringValue()) : FieldValue.issue(null, FieldIssue.INVALID);
            }
            case BOOLEAN -> {
                if (node.isBoolean()) yield FieldValue.ok(node.booleanValue());
                yield node.isString() ? booleanFromText(node.stringValue()) : FieldValue.issue(null, FieldIssue.INVALID);
            }
            case TIMESTAMP -> {
                if (node.isString()) yield timestampFromText(node.stringValue());
                if (node.isIntegralNumber() && node.canConvertToLong()) yield timestampFromEpochMillis(node.longValue());
                yield FieldValue.issue(null, FieldIssue.INVALID);
            }
        };
    }

    /** Header and key text: accepted as-is for {@code string}, coerced (and skipped) for the other types. */
    private static FieldValue fromText(String text, IndexedFieldType type) {
        if (text == null) return FieldValue.absent();
        return switch (type) {
            case STRING -> text(text);
            case LONG -> longFromText(text);
            case DOUBLE -> doubleFromText(text);
            case BOOLEAN -> booleanFromText(text);
            case TIMESTAMP -> timestampFromText(text);
        };
    }

    private static FieldValue text(String s) {
        return s.length() > MAX_STRING_CHARS ? FieldValue.issue(null, FieldIssue.TOO_LONG) : FieldValue.ok(s);
    }

    private static FieldValue longFromText(String s) {
        if (!LONG_TEXT.matcher(s).matches()) return FieldValue.issue(null, FieldIssue.INVALID);
        try {
            return FieldValue.issue(Long.parseLong(s), FieldIssue.COERCED);
        } catch (NumberFormatException e) {
            return FieldValue.issue(null, FieldIssue.INVALID);
        }
    }

    private static FieldValue doubleFromText(String s) {
        if (!DOUBLE_TEXT.matcher(s).matches()) return FieldValue.issue(null, FieldIssue.INVALID);
        double d = Double.parseDouble(s);
        return Double.isFinite(d) ? FieldValue.issue(d, FieldIssue.COERCED) : FieldValue.issue(null, FieldIssue.INVALID);
    }

    private static FieldValue booleanFromText(String s) {
        if ("true".equalsIgnoreCase(s)) return FieldValue.issue(true, FieldIssue.COERCED);
        if ("false".equalsIgnoreCase(s)) return FieldValue.issue(false, FieldIssue.COERCED);
        return FieldValue.issue(null, FieldIssue.INVALID);
    }

    /**
     * ISO-8601 with an offset or Z: accepted, normalised to UTC; a local date-time is read as UTC and coerced. java.time
     * reads {@code t} and {@code z} case-insensitively where DuckDB's cast does not, so lower case is coerced too.
     */
    private static FieldValue timestampFromText(String s) {
        boolean lowerCase = s.indexOf('t') >= 0 || s.indexOf('z') >= 0;
        try {
            return timestamp(OffsetDateTime.parse(s).withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime(), lowerCase);
        } catch (DateTimeParseException withOffset) {
            try {
                return timestamp(LocalDateTime.parse(s), true);
            } catch (DateTimeParseException local) {
                return FieldValue.issue(null, FieldIssue.INVALID);
            }
        }
    }

    private static FieldValue timestampFromEpochMillis(long millis) {
        try {
            return timestamp(LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC), true);
        } catch (DateTimeException outOfRange) {
            return FieldValue.issue(null, FieldIssue.INVALID);
        }
    }

    /** TIMESTAMP keeps microseconds: a finer value is truncated and coerced; years outside 1..9999 are invalid. */
    private static FieldValue timestamp(LocalDateTime t, boolean coerced) {
        if (t.getYear() < MIN_YEAR || t.getYear() > MAX_YEAR) return FieldValue.issue(null, FieldIssue.INVALID);
        LocalDateTime micros = t.truncatedTo(ChronoUnit.MICROS);
        return coerced || !micros.equals(t) ? FieldValue.issue(micros, FieldIssue.COERCED) : FieldValue.ok(micros);
    }
}
