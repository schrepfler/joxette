package com.joxette.reroute;

import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** Test-side access for the re-route benchmark ({@code com.joxette.bench}) to the runner's package-private seams. */
public final class BenchRerouteAccess {

    private BenchRerouteAccess() {}

    /** Every phase a job's thread spends time in ({@link RerouteTimings.Phase} name, nanoseconds), in order. */
    public static void timings(LocalRerouteRunner runner, BiConsumer<String, Long> sink) {
        runner.timings((phase, nanos) -> sink.accept(phase.name(), nanos));
    }

    /** Called after each applied chunk with the job as written. */
    public static void afterChunk(LocalRerouteRunner runner, Consumer<RerouteJob> hook) {
        runner.afterChunk(hook);
    }
}
