package com.joxette.management;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.joxette.api.error.ValidationException;

/** Spec 9.1: where a tagging rule's label comes from. */
public enum LabelFrom {
    LITERAL("literal"), VALUE("value"), FIRST_KEY("firstKey");

    private final String wire;

    LabelFrom(String wire) {
        this.wire = wire;
    }

    @JsonValue
    public String wire() {
        return wire;
    }

    /** Null is {@code literal} (the release-before-P2 shape). */
    @JsonCreator
    public static LabelFrom fromWire(String raw) {
        if (raw == null) return LITERAL;
        for (LabelFrom l : values()) if (l.wire.equals(raw)) return l;
        throw ValidationException.field("labelFrom", "must be literal, value or firstKey (got '" + raw + "')");
    }
}
