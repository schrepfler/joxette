package com.joxette.api.error;

import org.springframework.http.HttpStatus;

public class UpstreamUnavailableException extends JoxetteException {

    /** How a telemetry 503 is logged: it is an expected, client-visible state, not a server fault. */
    public enum Telemetry { NONE, OUTAGE, DISABLED }

    private final Telemetry telemetry;

    public UpstreamUnavailableException(String detail) {
        this(detail, null, Telemetry.NONE);
    }

    public UpstreamUnavailableException(String detail, Throwable cause) {
        this(detail, cause, Telemetry.NONE);
    }

    protected UpstreamUnavailableException(String detail, Throwable cause, Telemetry telemetry) {
        super(HttpStatus.SERVICE_UNAVAILABLE, ErrorTypes.UPSTREAM_UNAVAILABLE,
                "Upstream Unavailable", detail, ErrorCodes.UPSTREAM_UNAVAILABLE, cause);
        this.telemetry = telemetry;
    }

    public Telemetry telemetryKind() {
        return telemetry;
    }

    public static UpstreamUnavailableException broker(String brokerId, Throwable cause) {
        return new UpstreamUnavailableException("Broker unavailable: " + brokerId, cause);
    }

    public static UpstreamUnavailableException brokerTimeout(String brokerId) {
        return new UpstreamUnavailableException("Broker did not respond in time: " + brokerId);
    }

    public static UpstreamUnavailableException objectStore(String detail, Throwable cause) {
        return new UpstreamUnavailableException("Object store unavailable: " + detail, cause);
    }

    public static UpstreamUnavailableException objectStoreNotConfigured() {
        return new UpstreamUnavailableException(
                "Object store not configured — set joxette.object-store.bucket to enable exports");
    }

    public static UpstreamUnavailableException database(String detail, Throwable cause) {
        return new UpstreamUnavailableException("Database unavailable: " + detail, cause);
    }

    public static UpstreamUnavailableException telemetry(String detail, Throwable cause) {
        return new UpstreamUnavailableException("Telemetry unavailable: " + detail, cause, Telemetry.OUTAGE);
    }

    public static UpstreamUnavailableException telemetryDisabled() {
        return new UpstreamUnavailableException(
                "Telemetry unavailable: reads are disabled — set joxette.telemetry.query.enabled=true",
                null, Telemetry.DISABLED);
    }
}
