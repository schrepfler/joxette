package com.joxette.reroute;

import java.time.Instant;
import java.util.List;
import java.util.Set;

/**
 * A re-route job (spec 11.12). {@code from}/{@code to} are null for a whole-topic job. {@code pinnedJson} is the
 * pinned rules' JSON, opaque here (see the PinnedRules type).
 */
public record RerouteJob(
        String id, String topic, Instant from, Instant to, boolean wholeTopic, Set<String> scope,
        List<String> sourceTypes, RerouteStatus status, String node, Instant createdAt, Instant startedAt,
        Instant finishedAt, String pinnedJson, RerouteProgress progress, RerouteCounts counts,
        boolean knownEntitiesApproximate, boolean knownEntitiesStale, boolean confirmPreLedgerErasures,
        boolean cancelRequested, RerouteError error) {

    /** {@code reason} is a stable code, {@code message} human-readable. */
    public record RerouteError(String reason, String message) {}

    public RerouteJob withStatus(RerouteStatus s) {
        return new RerouteJob(id, topic, from, to, wholeTopic, scope, sourceTypes, s, node, createdAt, startedAt,
                finishedAt, pinnedJson, progress, counts, knownEntitiesApproximate, knownEntitiesStale,
                confirmPreLedgerErasures, cancelRequested, error);
    }
}
