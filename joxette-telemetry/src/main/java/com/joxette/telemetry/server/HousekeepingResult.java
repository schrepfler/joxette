package com.joxette.telemetry.server;

import java.time.Duration;
import java.util.List;
import java.util.Map;

public record HousekeepingResult(Map<String, Long> rowsDeleted, List<String> failedSteps, Duration duration) {
    public HousekeepingResult {
        rowsDeleted = Map.copyOf(rowsDeleted);
        failedSteps = List.copyOf(failedSteps);
    }

    public boolean succeeded() {
        return failedSteps.isEmpty();
    }
}
