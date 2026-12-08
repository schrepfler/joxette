package com.joxette.index;

/** Why a stored field value is not a faithful copy of the source (spec 5.5, meter tag {@code reason}). */
public enum FieldIssue {
    COERCED("coerced"), INVALID("invalid"), NON_SCALAR("non_scalar"), TOO_LONG("too_long"), DUPLICATE_KEY("duplicate_key");

    private final String tag;

    FieldIssue(String tag) { this.tag = tag; }

    public String tag() { return tag; }
}
