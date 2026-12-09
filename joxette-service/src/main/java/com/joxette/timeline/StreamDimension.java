package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

/** One lane / colour dimension, or one filter key. {@code arg} is the header key or JSON path. */
public record StreamDimension(Kind kind, String arg) {

    public enum Kind { TOPIC, PARTITION, MESSAGE_TYPE, KEY, HEADER, JSON, ENTITY, MATCHER }

    public static final StreamDimension TOPIC = new StreamDimension(Kind.TOPIC, null);
    public static final StreamDimension PARTITION = new StreamDimension(Kind.PARTITION, null);

    /**
     * {@code lanesBy} / {@code colourBy}: topic, partition, messageType, header:&lt;k&gt;, json:&lt;path&gt;, entity:&lt;type&gt;,
     * matcher:&lt;type&gt; (spec 8.8: the id of the matcher that produced the row's &lt;type&gt; id, from the metadata index).
     */
    public static StreamDimension lane(String raw, String field) {
        StreamDimension d = parse(raw, field);
        if (d.kind() == Kind.KEY) {
            throw ValidationException.field(field, "'key' is a filter key, not a lane dimension");
        }
        return d;
    }

    /** A filter key: the lane dimensions plus {@code key}. */
    public static StreamDimension filterKey(String raw, String field) {
        return parse(raw, field);
    }

    private static StreamDimension parse(String raw, String field) {
        if (raw == null) throw ValidationException.field(field, "is required");
        switch (raw) {
            case "topic": return TOPIC;
            case "partition": return PARTITION;
            case "messageType": return new StreamDimension(Kind.MESSAGE_TYPE, null);
            case "key": return new StreamDimension(Kind.KEY, null);
            default: break;
        }
        if (raw.startsWith("header:")) {
            String key = raw.substring("header:".length());
            if (!StreamLimits.HEADER_KEY.matcher(key).matches()) {
                throw ValidationException.field(field, "header key must match " + StreamLimits.HEADER_KEY.pattern());
            }
            return new StreamDimension(Kind.HEADER, key);
        }
        if (raw.startsWith("json:")) {
            String path = raw.substring("json:".length());
            if (!StreamLimits.JSON_PATH.matcher(path).matches()) {
                throw ValidationException.field(field, "JSON path must look like $.a.b[0] (got '" + path + "')");
            }
            return new StreamDimension(Kind.JSON, path);
        }
        if (raw.startsWith("entity:")) {
            String type = raw.substring("entity:".length());
            if (!StreamLimits.ENTITY_TYPE.matcher(type).matches()) {
                throw ValidationException.field(field, "entity type must match " + StreamLimits.ENTITY_TYPE.pattern()
                        + " (got '" + type + "')");
            }
            return new StreamDimension(Kind.ENTITY, type);
        }
        if (raw.startsWith("matcher:")) {
            String type = raw.substring("matcher:".length());
            if (!StreamLimits.ENTITY_TYPE.matcher(type).matches()) {
                throw ValidationException.field(field, "matcher entity type must match " + StreamLimits.ENTITY_TYPE.pattern()
                        + " (got '" + type + "')");
            }
            return new StreamDimension(Kind.MATCHER, type);
        }
        throw ValidationException.field(field, "must be topic, partition, messageType, header:<key>, json:<path>, "
                + "entity:<type> or matcher:<type> (got '" + raw + "')");
    }

    /** The wire form, the inverse of parsing. */
    public String wire() {
        return switch (kind) {
            case TOPIC -> "topic";
            case PARTITION -> "partition";
            case MESSAGE_TYPE -> "messageType";
            case KEY -> "key";
            case HEADER -> "header:" + arg;
            case JSON -> "json:" + arg;
            case ENTITY -> "entity:" + arg;
            case MATCHER -> "matcher:" + arg;
        };
    }
}
