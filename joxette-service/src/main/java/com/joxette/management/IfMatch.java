package com.joxette.management;

import java.util.ArrayList;
import java.util.List;

/**
 * Parses an {@code If-Match} header into bare rule-list versions (spec 5.6).
 *
 * <p>Only an absent header, a blank one or {@code *} mean "unconditional". Anything else is a condition and fails closed:
 * {@code ""} and {@code W/""} yield the empty tag, which no version ever equals, so the comparison answers 412.
 * Lists are comma-separated (RFC 9110); {@link #matches} succeeds if any member equals the current version. Weak tags
 * ({@code W/"x"}) are compared leniently (as {@code x}); our producers must emit the strong form {@code "<version>"}.
 * Bare tags ({@code abc}) are accepted for convenience; unbalanced quotes ({@code "abc}) are kept literally, so they
 * never match a version.
 */
public final class IfMatch {

    private IfMatch() {}

    /** The empty tag: never equal to a version. */
    private static final String NEVER = "";

    /** Null when unconditional (absent, blank or {@code *}); otherwise the first member's tag (possibly empty = never matches). */
    public static String parse(String header) {
        List<String> tags = tags(header);
        return tags == null ? null : tags.get(0);
    }

    /** Null when unconditional; otherwise the tags of every list member, quotes and {@code W/} stripped (empty string = never matches). */
    public static List<String> tags(String header) {
        if (header == null) return null;
        String v = header.trim();
        if (v.isEmpty() || v.equals("*")) return null;
        List<String> tags = new ArrayList<>();
        for (String member : v.split(",", -1)) tags.add(tag(member));
        return tags;
    }

    /** True when the header is unconditional or any member equals {@code currentVersion}. */
    public static boolean matches(String header, String currentVersion) {
        List<String> tags = tags(header);
        if (tags == null) return true;
        return currentVersion != null && !currentVersion.isEmpty() && tags.contains(currentVersion);
    }

    private static String tag(String member) {
        String v = member.trim();
        if (v.startsWith("W/")) v = v.substring(2).trim();
        if (v.length() >= 2 && v.startsWith("\"") && v.endsWith("\"")) v = v.substring(1, v.length() - 1);
        return v.isEmpty() ? NEVER : v;
    }
}
