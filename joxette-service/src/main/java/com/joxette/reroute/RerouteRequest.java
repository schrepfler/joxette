package com.joxette.reroute;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Body of {@code POST /reroute-jobs} (spec 11.12, 5.2, 5.7). {@code expected} holds the rule-list versions the client
 * saw (the editors' {@code ETag}s): {@code matchersVersions} by entity type, {@code rulesVersion} of the tagging
 * rules and {@code fieldsVersion} of the indexed fields; a mismatch is a {@code 412}.
 */
public record RerouteRequest(String topic, Instant from, Instant to, Boolean wholeTopic, Set<String> scope,
                             List<String> sourceTypes, Expected expected, Boolean confirmPreLedgerErasures) {

    /** The flags are boxed so an absent one binds (Jackson 3 rejects null for a primitive); absent means false. */
    public RerouteRequest {
        wholeTopic = Boolean.TRUE.equals(wholeTopic);
        confirmPreLedgerErasures = Boolean.TRUE.equals(confirmPreLedgerErasures);
    }

    public record Expected(Map<String, String> matchersVersions, String rulesVersion, String fieldsVersion) {}
}
