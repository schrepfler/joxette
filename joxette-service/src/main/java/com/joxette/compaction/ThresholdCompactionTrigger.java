package com.joxette.compaction;

import java.util.List;

/**
 * Asks for a {@link TriggerSource#THRESHOLD} compaction run over {@code targets} (entity types
 * and {@code "general:<topic>"} entries). Production routes it through the compaction singleton
 * ({@link SingletonThresholdCompactionTrigger}), which rejects it while any run is in progress.
 */
@FunctionalInterface
public interface ThresholdCompactionTrigger {

    enum Outcome { ACCEPTED, BUSY }

    Outcome trigger(List<String> targets);
}
