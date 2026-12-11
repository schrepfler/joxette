package com.joxette.bench;

import java.util.Locale;
import java.util.OptionalDouble;

/**
 * The go/no-go before building a dataset's lakes: its storage estimate against the free disk where the store keeps its
 * objects and the lakes' work directory lives.
 *
 * <p>Estimate: bytes per message (measured on a smaller tier built earlier in the same run, else
 * {@value #DEFAULT_BYTES_PER_MESSAGE}, the S1 measurement of Task 4) × messages × {@value #LAKES} lakes × 1.1.
 * S2 and S3 need at least {@value #FLOOR_GB} GB whatever the estimate (the brief's floor).
 */
final class DiskBudget {

    static final double DEFAULT_BYTES_PER_MESSAGE = 6_900;
    static final int LAKES = 3;
    static final double HEADROOM = 1.1;
    static final long FLOOR_GB = 60;
    private static final long GB = 1_000_000_000L;

    record Check(boolean fits, long requiredBytes, long freeBytes, String message) {}

    private DiskBudget() {
    }

    /** The storage a dataset of {@code messages} needs, from {@code measuredBytesPerMessage} (per lake) when known. */
    static long estimate(long messages, OptionalDouble measuredBytesPerMessage) {
        double perMessage = measuredBytesPerMessage.orElse(DEFAULT_BYTES_PER_MESSAGE);
        return Math.round(perMessage * messages * LAKES * HEADROOM);
    }

    /** {@code estimate}, raised to the floor for S2 and S3. */
    static long required(String dataset, long estimate) {
        boolean big = dataset.equals("S2") || dataset.equals("S3");
        return big ? Math.max(estimate, FLOOR_GB * GB) : estimate;
    }

    static Check check(String dataset, long requiredBytes, long freeBytes) {
        boolean fits = freeBytes >= requiredBytes;
        String message = String.format(Locale.ROOT, "%s needs about %s of disk (3 lakes, +10 %%%s) and %s is free: %s",
                dataset, gb(requiredBytes), dataset.equals("S2") || dataset.equals("S3") ? ", floor " + FLOOR_GB + " GB" : "",
                gb(freeBytes), fits ? "building it" : "abort before building it (free disk where rustfs stores its"
                        + " data and the lakes' work directory live, or run a smaller -Dbench.tier)");
        return new Check(fits, requiredBytes, freeBytes, message);
    }

    static String gb(long bytes) {
        return String.format(Locale.ROOT, "%.1f GB", bytes / (double) GB);
    }
}
