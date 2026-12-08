package com.joxette.index;

/** One extracted field: {@code value} (null = NULL) and, when not a faithful copy, the {@code issue} that skips it. */
public record FieldValue(Object value, FieldIssue issue) {

    private static final FieldValue ABSENT = new FieldValue(null, null);

    public static FieldValue absent() { return ABSENT; }

    public static FieldValue ok(Object value) { return new FieldValue(value, null); }

    public static FieldValue issue(Object value, FieldIssue issue) { return new FieldValue(value, issue); }

    public boolean skipped() { return issue != null; }
}
