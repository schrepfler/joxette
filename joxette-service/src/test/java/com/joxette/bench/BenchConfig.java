package com.joxette.bench;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Benchmark run settings, read from {@code -Dbench.*} system properties. */
public record BenchConfig(String tier, String mode, Optional<Path> seed,
                          List<LatencyProfile> profiles, Path resultsDir) {

    public static BenchConfig fromSystemProperties() {
        String tier = System.getProperty("bench.tier", "S1");
        String mode = System.getProperty("bench.mode", "full");
        Optional<Path> seed = Optional.ofNullable(System.getProperty("bench.seed"))
                .filter(s -> !s.isBlank()).map(Path::of);
        List<LatencyProfile> profiles = Arrays.stream(
                        System.getProperty("bench.profiles", "P0,P1,P2").split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).map(LatencyProfile::valueOf).toList();
        String runId = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").format(LocalDateTime.now());
        return new BenchConfig(tier, mode, seed, profiles,
                Path.of("target", "bench-results", runId));
    }
}
