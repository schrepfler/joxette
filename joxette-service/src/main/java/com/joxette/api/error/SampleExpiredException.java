package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/** 410: a preview {@code sampleId} this node does not hold (never issued here, expired or evicted); re-sample. */
public class SampleExpiredException extends JoxetteException {

    public SampleExpiredException(String sampleId) {
        super(HttpStatus.GONE, ErrorTypes.SAMPLE_EXPIRED, "Sample Expired",
                "Preview sample '" + sampleId + "' is not held by this node (expired or evicted); request a new sample",
                ErrorCodes.SAMPLE_EXPIRED);
        withReason("sample-expired");
    }
}
