package com.joxette.bench.query;

import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

/**
 * The warm-run noise rule (spec 6.5): the median's 95 % bootstrap interval ({@value #RESAMPLES} resamples, fixed seed),
 * stable when the interval lies within ±5 % of the median (both ends, not the half-width: a lopsided interval can have a
 * small half-width and one end outside) and at least {@value #MIN_RUNS} samples were taken. Two
 * layouts differ only when their intervals don't overlap.
 */
public final class NoiseRule {

    public static final int MIN_RUNS = 5;
    public static final int MAX_RUNS = 25;
    static final int RESAMPLES = 2000;
    static final double TOLERANCE = 0.05;
    private static final long SEED = 0x5EED_B007L;

    /**
     * @param median the samples' median (ms)
     * @param lo     the bootstrap interval's 2.5th percentile of resampled medians
     * @param hi     its 97.5th percentile
     * @param p90    the samples' 90th percentile (nearest rank)
     */
    public record Outcome(boolean stable, double median, double lo, double hi, double p90) {}

    private NoiseRule() {
    }

    public static Outcome evaluate(List<Double> samplesMs) {
        if (samplesMs.isEmpty()) throw new IllegalArgumentException("no samples");
        double[] xs = samplesMs.stream().mapToDouble(Double::doubleValue).toArray();
        double[] sorted = xs.clone();
        Arrays.sort(sorted);
        double median = median(sorted);
        double p90 = sorted[Math.max(0, (int) Math.ceil(0.9 * sorted.length) - 1)];
        SplittableRandom random = new SplittableRandom(SEED);
        double[] medians = new double[RESAMPLES];
        double[] resample = new double[xs.length];
        for (int r = 0; r < RESAMPLES; r++) {
            for (int i = 0; i < xs.length; i++) resample[i] = xs[random.nextInt(xs.length)];
            Arrays.sort(resample);
            medians[r] = median(resample);
        }
        Arrays.sort(medians);
        double lo = percentile(medians, 0.025);
        double hi = percentile(medians, 0.975);
        return new Outcome(stable(xs.length, median, lo, hi), median, lo, hi, p90);
    }

    /** Spec 6.5: at least {@value #MIN_RUNS} samples and the whole interval within ±5 % of the median, on each side. */
    public static boolean stable(int n, double median, double lo, double hi) {
        return n >= MIN_RUNS && lo >= (1 - TOLERANCE) * median && hi <= (1 + TOLERANCE) * median;
    }

    /** Whether two outcomes differ: their intervals don't overlap (touching counts as overlapping). */
    public static boolean differ(Outcome a, Outcome b) {
        return a.hi() < b.lo() || b.hi() < a.lo();
    }

    private static double median(double[] sorted) {
        int n = sorted.length;
        return n % 2 == 1 ? sorted[n / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
    }

    /** Nearest-rank percentile of a sorted array. */
    private static double percentile(double[] sorted, double q) {
        int rank = (int) Math.ceil(q * sorted.length);
        return sorted[Math.min(sorted.length - 1, Math.max(0, rank - 1))];
    }
}
