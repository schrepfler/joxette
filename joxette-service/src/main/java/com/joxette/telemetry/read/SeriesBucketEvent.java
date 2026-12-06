package com.joxette.telemetry.read;

import java.time.Instant;

/** A pushed bucket on the multiplexed metrics stream; {@code series} is the request value verbatim. */
public record SeriesBucketEvent(String series, Instant t, Double value, Double min, Double max) {

    public static SeriesBucketEvent of(String series, SeriesBucket b) {
        return new SeriesBucketEvent(series, b.t(), b.value(), b.min(), b.max());
    }
}
