package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/** 412: an {@code If-Match} version no longer matches the stored rule list (spec 5.6). */
public class PreconditionFailedException extends JoxetteException {

    private final String currentVersion;

    public PreconditionFailedException(String detail, String currentVersion) {
        super(HttpStatus.PRECONDITION_FAILED, ErrorTypes.PRECONDITION_FAILED, "Precondition Failed", detail,
                ErrorCodes.PRECONDITION_FAILED);
        this.currentVersion = currentVersion;
    }

    @Override
    public PreconditionFailedException withReason(String reason) {
        super.withReason(reason);
        return this;
    }

    /** The stored list's version now (the {@code currentVersion} extension). */
    public String currentVersion() {
        return currentVersion;
    }

    public static PreconditionFailedException listChanged(String what, String expected, String current) {
        return new PreconditionFailedException("The " + what + " changed: If-Match \"" + expected
                + "\" no longer matches the stored version \"" + current + "\"", current);
    }

    /**
     * A conditional write that lost to a concurrent writer of the same config database (DuckDB write-write conflict or a
     * constraint violation). The winner may not have committed yet, so no {@code currentVersion}: the client reloads.
     */
    public static PreconditionFailedException concurrentWrite(String what) {
        return new PreconditionFailedException("The " + what + " were changed by a concurrent writer; reload and retry", null)
                .withReason("concurrent-write");
    }
}
