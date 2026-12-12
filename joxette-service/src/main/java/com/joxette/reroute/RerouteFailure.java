package com.joxette.reroute;

/** A re-route job step failed for a stable {@code reason} code (spec 11.12); the job ends FAILED with it. */
public class RerouteFailure extends RuntimeException {

    private final String reason;

    public RerouteFailure(String reason) {
        this(reason, reason, null);
    }

    public RerouteFailure(String reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public String reason() {
        return reason;
    }
}
