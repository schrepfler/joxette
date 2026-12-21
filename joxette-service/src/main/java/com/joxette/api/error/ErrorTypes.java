package com.joxette.api.error;

import java.net.URI;

/**
 * Canonical problem type URIs. These are stable identifiers that clients match on,
 * independent of the human-readable title or detail.
 */
public final class ErrorTypes {

    public static final URI NOT_FOUND            = URI.create("https://joxette.dev/problems/not-found");
    public static final URI VALIDATION           = URI.create("https://joxette.dev/problems/validation");
    public static final URI CONFLICT             = URI.create("https://joxette.dev/problems/conflict");
    public static final URI PRECONDITION_FAILED  = URI.create("https://joxette.dev/problems/precondition-failed");
    public static final URI SAMPLE_EXPIRED       = URI.create("https://joxette.dev/problems/sample-expired");
    public static final URI UPSTREAM_UNAVAILABLE = URI.create("https://joxette.dev/problems/upstream-unavailable");
    public static final URI INVALID_CURSOR       = URI.create("https://joxette.dev/problems/invalid-cursor");
    public static final URI INTERNAL             = URI.create("https://joxette.dev/problems/internal");
    public static final URI FORBIDDEN            = URI.create("https://joxette.dev/problems/forbidden");
    public static final URI UNAUTHORIZED         = URI.create("https://joxette.dev/problems/unauthorized");
    public static final URI REQUEST_CANCELLED    = URI.create("https://joxette.dev/problems/request-cancelled");
    public static final URI SNAPSHOT_VERIFICATION_FAILED =
            URI.create("https://joxette.dev/problems/snapshot-verification-failed");
    public static final URI STREAM_INTERRUPTED   = URI.create("https://joxette.dev/problems/stream-interrupted");
    public static final URI SOL_PARSE            = URI.create("https://joxette.dev/problems/sol-parse");
    public static final URI SOL_PARAM            = URI.create("https://joxette.dev/problems/sol-param");

    private ErrorTypes() {}
}
