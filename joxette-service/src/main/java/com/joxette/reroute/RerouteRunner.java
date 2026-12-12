package com.joxette.reroute;

/** Runs a stored {@code PENDING} re-route job. {@link RerouteJobService#submit} and {@code resume} hand jobs to it. */
public interface RerouteRunner {

    /** Starts the job asynchronously; returns at once. */
    void start(String jobId);
}
