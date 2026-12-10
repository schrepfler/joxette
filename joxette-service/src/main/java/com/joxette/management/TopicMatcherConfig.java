package com.joxette.management;

/**
 * One message tagging rule ({@code topic_message_type_matchers}, spec 9.1). Rules run in {@code ordinal} order; the
 * first that extracts a label wins and the general row's {@code message_type} is that label: the literal
 * {@code messageType} ({@code labelFrom = literal}), the extracted value ({@code value}, 1–128 characters of
 * {@code [A-Za-z0-9._:/-]}), or the value's first object key ({@code firstKey}, source value, no expression).
 */
public record TopicMatcherConfig(
        String topic,
        Integer id,
        Integer ordinal,
        String messageType,
        LabelFrom labelFrom,
        IdSource idSource,
        String idExpression
) {
    /** A literal rule (the shape before P2). */
    public TopicMatcherConfig(String topic, String messageType, IdSource idSource, String idExpression) {
        this(topic, null, null, messageType, LabelFrom.LITERAL, idSource, idExpression);
    }

    public TopicMatcherConfig withId(Integer newId) {
        return new TopicMatcherConfig(topic, newId, ordinal, messageType, labelFrom, idSource, idExpression);
    }
}
