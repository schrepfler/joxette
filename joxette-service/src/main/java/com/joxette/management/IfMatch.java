package com.joxette.management;

/** Parses an {@code If-Match} header into a bare rule-list version (spec 5.6). */
public final class IfMatch {

    private IfMatch() {}

    /** Null when the header is absent, blank or {@code *} (unconditional); otherwise the tag without {@code W/} and quotes. */
    public static String parse(String header) {
        if (header == null) return null;
        String v = header.trim();
        if (v.isEmpty() || v.equals("*")) return null;
        if (v.startsWith("W/")) v = v.substring(2).trim();
        if (v.length() >= 2 && v.startsWith("\"") && v.endsWith("\"")) v = v.substring(1, v.length() - 1);
        return v.isEmpty() ? null : v;
    }
}
