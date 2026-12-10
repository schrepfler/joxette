package com.joxette.api.error;

import org.springframework.http.HttpStatus;

import java.util.regex.Pattern;

/** 410: a preview {@code sampleId} this node does not hold (never issued here, expired or evicted); re-sample. */
public class SampleExpiredException extends JoxetteException {

    /** Ids this node issues ({@code UUID.toString()}); anything else is not echoed back. */
    private static final Pattern ISSUED = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    public SampleExpiredException(String sampleId) {
        super(HttpStatus.GONE, ErrorTypes.SAMPLE_EXPIRED, "Sample Expired",
                (sampleId != null && ISSUED.matcher(sampleId).matches() ? "Preview sample '" + sampleId + "'" : "This preview sample")
                        + " is not held by this node (expired or evicted); request a new sample",
                ErrorCodes.SAMPLE_EXPIRED);
        withReason("sample-expired");
    }
}
