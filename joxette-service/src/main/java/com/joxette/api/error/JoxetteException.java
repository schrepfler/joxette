package com.joxette.api.error;

import org.springframework.http.HttpStatus;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Base type for all domain exceptions that should surface as RFC 7807 ProblemDetail
 * responses. Carries the status, type URI, title, detail message, and a stable
 * machine-readable error code that the {@link GlobalExceptionHandler} copies into
 * the response body.
 */
public abstract class JoxetteException extends RuntimeException {

    private final HttpStatus status;
    private final URI type;
    private final String title;
    private final String errorCode;
    /** Machine-readable sub-case rendered as the {@code reason} problem extension; null when unset. Set before throwing. */
    private String reason;
    /** Further problem extensions (e.g. {@code completeFrom}); empty when none. Set before throwing. */
    private final Map<String, Object> extra = new LinkedHashMap<>();
    /** Sent as the {@code Retry-After} header (whole seconds, rounded up); null when unset. Set before throwing. */
    private java.time.Duration retryAfter;

    protected JoxetteException(HttpStatus status, URI type, String title, String detail, String errorCode) {
        super(detail);
        this.status = Objects.requireNonNull(status, "status");
        this.type = Objects.requireNonNull(type, "type");
        this.title = Objects.requireNonNull(title, "title");
        this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
    }

    protected JoxetteException(HttpStatus status, URI type, String title, String detail, String errorCode, Throwable cause) {
        super(detail, cause);
        this.status = Objects.requireNonNull(status, "status");
        this.type = Objects.requireNonNull(type, "type");
        this.title = Objects.requireNonNull(title, "title");
        this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
    }

    public HttpStatus status() {
        return status;
    }

    public URI type() {
        return type;
    }

    public String title() {
        return title;
    }

    public String detail() {
        return getMessage();
    }

    public String errorCode() {
        return errorCode;
    }

    /** Adds a named problem extension, rendered next to {@code reason}; returns this exception for {@code throw} chaining. */
    public JoxetteException withExtension(String name, Object value) {
        extra.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
        return this;
    }

    public Map<String, Object> extensions() {
        return Map.copyOf(extra);
    }

    public String reason() {
        return reason;
    }

    /**
     * Sets the {@code reason} extension ({@code superseded}, {@code sample-expired}, {@code stamp-not-registered}, ...) and
     * returns this exception (call it before {@code throw}; subclasses narrow the return type), so {@code throw new ConflictException("...").withReason("superseded")} reads as one statement.
     */
    public JoxetteException withReason(String reason) {
        this.reason = reason;
        return this;
    }

    public java.time.Duration retryAfter() {
        return retryAfter;
    }

    /** Asks the client to wait {@code after} before repeating the request ({@code Retry-After}); returns this exception. */
    public JoxetteException withRetryAfter(java.time.Duration after) {
        this.retryAfter = Objects.requireNonNull(after, "after");
        return this;
    }
}
