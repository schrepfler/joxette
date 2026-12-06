package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;

/**
 * A telemetry query timed out while it was still queued behind another query (or an attach),
 * so it never ran. The lake itself is not known to be down: live pollers skip the tick
 * instead of reporting an outage.
 */
public final class TelemetryQueuedTimeoutException extends UpstreamUnavailableException {

    public TelemetryQueuedTimeoutException(String detail, Throwable cause) {
        super("Telemetry unavailable: " + detail, cause, Telemetry.OUTAGE);
    }
}
