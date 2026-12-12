package com.joxette.reroute;

/** Lifecycle of a re-route job (spec 11.12). {@code INTERRUPTED} is not terminal: it can be resumed. */
public enum RerouteStatus {
    PENDING, WAITING_CONFIG, RUNNING, WAITING_LOCK, WAITING_SINK, REBUILDING_KNOWN_ENTITIES, CANCELLING,
    CANCELLED, SUCCEEDED, FAILED, SUPERSEDED, INTERRUPTED;

    public boolean terminal() {
        return this == CANCELLED || this == SUCCEEDED || this == FAILED || this == SUPERSEDED;
    }
}
