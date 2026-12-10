package com.joxette.replay;

import com.joxette.index.ParsedValue;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Spec 9.1: the general row's label. Rules run in order; the first that yields a label wins. {@code literal}: its label
 * when its expression extracts a value; {@code value}: the extracted text when it is 1–128 characters of
 * {@code [A-Za-z0-9._:/-]}, else no label; {@code firstKey}: the first key, in document order, of the value's top-level
 * object (strict parse: a duplicate key anywhere, invalid JSON, a non-object or {@code {}} yields none), same check.
 * A rule that yields no label does not stop the next rule from labelling the message. A {@code value} rule whose extracted
 * value is a JSON number or boolean is labelled by its text when that passes the check; an object, array or JSON
 * {@code null} yields no label. All rules share the message's single {@link ParsedValue} parse.
 */
public final class TaggingLabels {

    public static final Pattern LABEL = Pattern.compile("[A-Za-z0-9._:/-]{1,128}");

    /**
     * The label and the deciding rule's position: its index in the list passed to {@link #label}, not the rule's stored
     * {@code ordinal()}. For a stored list (ordered by ordinal, renumbered on every write) the two agree; for a preview
     * draft it is the draft position, which has no stored ordinal yet.
     */
    public record Result(String label, int ordinal) {}

    private TaggingLabels() {}

    public static String firstKey(ParsedValue parsed) {
        JsonNode tree = parsed.tree();
        if (tree == null || !tree.isObject() || tree.isEmpty()) return null;
        String key = tree.properties().iterator().next().getKey();
        return LABEL.matcher(key).matches() ? key : null;
    }

    /** The first rule's label, or null when no rule labels the message. Never logs message values. */
    public static Result label(EntityIdExtractor extractor, KafkaMessage message, ParsedValue parsed,
                               List<TopicMatcherConfig> rules, boolean logFailures) {
        for (int i = 0; i < rules.size(); i++) {
            TopicMatcherConfig r = rules.get(i);
            LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
            String label = switch (from) {
                case LITERAL -> extractor.extractDetailed(message, parsed, r.idSource(), r.idExpression(), logFailures)
                        .value().isPresent() ? r.messageType() : null;
                case VALUE -> extractor.extractDetailed(message, parsed, r.idSource(), r.idExpression(), logFailures)
                        .value().filter(v -> LABEL.matcher(v).matches()).orElse(null);
                case FIRST_KEY -> firstKey(parsed);
            };
            if (label != null) return new Result(label, i);
        }
        return null;
    }
}
