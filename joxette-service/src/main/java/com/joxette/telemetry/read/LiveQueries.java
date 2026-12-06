package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;

/** What {@link TelemetryLiveHub} needs from the lake. Each call may throw UpstreamUnavailableException. */
public interface LiveQueries {

    /** Latest snapshot id of the telemetry lake; cheap, used for change detection. */
    long snapshotId();

    /** Non-empty buckets among the two trailing buckets (previous + current) at {@code now}. */
    List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now);

    FlowGraph flow(Instant from, Instant to);
}
