package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/**
 * 503: the client cancelled its request ({@code POST /timeline/requests/{id}/cancel}). Joxette has no 499; the client has
 * gone, so the body is best effort. Logged at DEBUG, never WARN.
 */
public class RequestCancelledException extends JoxetteException {

    public RequestCancelledException() {
        super(HttpStatus.SERVICE_UNAVAILABLE, ErrorTypes.REQUEST_CANCELLED, "Request Cancelled",
                "The request was cancelled by the client", ErrorCodes.REQUEST_CANCELLED);
    }
}
