package com.joxette.bench;

/** Network profiles applied as downstream toxics between the benchmark and the object store. */
public enum LatencyProfile {
    P0(0, 0, null),
    P1(20, 5, 102_400),
    P2(80, 20, 25_600);

    private final int latencyMs;
    private final int jitterMs;
    private final Integer bandwidthKbps;

    LatencyProfile(int latencyMs, int jitterMs, Integer bandwidthKbps) {
        this.latencyMs = latencyMs;
        this.jitterMs = jitterMs;
        this.bandwidthKbps = bandwidthKbps;
    }

    public int latencyMs() { return latencyMs; }

    public int jitterMs() { return jitterMs; }

    /** KB/s, or null for unlimited. */
    public Integer bandwidthKbps() { return bandwidthKbps; }
}
