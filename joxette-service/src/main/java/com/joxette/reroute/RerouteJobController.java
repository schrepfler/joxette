package com.joxette.reroute;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Re-route jobs: rebuild recorded rows under today's rules (matcher-editor spec 11.12; writes need {@code X-API-Key}). */
@Tag(name = "Reroute", description = "Rebuild a topic's entity rows, message types and metadata under the rules saved now.")
@RestController
@RequestMapping(value = "/reroute-jobs", produces = MediaType.APPLICATION_JSON_VALUE)
public class RerouteJobController {

    private static final int DEFAULT_LIMIT = 20;

    private final RerouteJobService service;

    public RerouteJobController(RerouteJobService service) {
        this.service = service;
    }

    @Operation(summary = "Submit a re-route job",
            description = "202 with the PENDING job. 400 on an invalid window, scope or topic, or a missing "
                    + "confirmPreLedgerErasures; 409 (reason multi-process-catalog, active-job, erasure-ledger-key-unset, "
                    + "erasure-ledger-key-missing); 412 when `expected` versions are stale; 503 without a compaction role.")
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<JobView> submitRerouteJob(@RequestBody RerouteRequest body) throws SQLException {
        return ResponseEntity.accepted().body(JobView.of(service.submit(body)));
    }

    @Operation(summary = "Estimate a job's size",
            description = "Source messages (distinct positions for entity_only topics) of the window (or the whole topic) and the time they take at "
                    + "joxette.reroute.estimate-messages-per-hour. 400 on an invalid window or topic. A read: no API key.")
    @GetMapping("/estimate")
    public RerouteJobService.Estimate estimateRerouteJob(@RequestParam String topic,
                                                         @RequestParam(required = false) Instant from,
                                                         @RequestParam(required = false) Instant to,
                                                         @RequestParam(required = false) Boolean wholeTopic,
                                                         @RequestParam(required = false) List<String> sourceTypes)
            throws SQLException {
        return service.estimate(new RerouteRequest(topic, from, to, wholeTopic, null, sourceTypes, null, null));
    }

    @Operation(summary = "Jobs, newest first")
    @GetMapping
    public List<JobView> listRerouteJobs(@RequestParam(required = false) String topic,
                              @RequestParam(defaultValue = "" + DEFAULT_LIMIT) int limit) throws SQLException {
        return service.list(topic, limit).stream().map(JobView::of).toList();
    }

    @Operation(summary = "One job")
    @GetMapping("/{id}")
    public JobView getRerouteJob(@PathVariable String id) throws SQLException {
        return JobView.of(service.get(id));
    }

    @Operation(summary = "Cancel a job",
            description = "PENDING, WAITING_CONFIG and INTERRUPTED jobs are CANCELLED at once; a running one is "
                    + "cancelled by its runner. A terminal job is a 409.")
    @DeleteMapping("/{id}")
    public JobView cancelRerouteJob(@PathVariable String id) throws SQLException {
        return JobView.of(service.cancel(id));
    }

    @Operation(summary = "Resume an INTERRUPTED job",
            description = "Back to PENDING. 409 when the job isn't INTERRUPTED or its pinned rules are no longer current.")
    @PostMapping("/{id}/resume")
    public JobView resumeRerouteJob(@PathVariable String id) throws SQLException {
        return JobView.of(service.resume(id));
    }

    /** The job as the API shows it: the stored pin is parsed into {@code pinned}. */
    public record JobView(String id, String topic, Instant from, Instant to, boolean wholeTopic, Set<String> scope,
                          List<String> sourceTypes, RerouteStatus status, String node, Instant createdAt,
                          Instant startedAt, Instant finishedAt, Pinned pinned, RerouteProgress progress,
                          RerouteCounts counts, boolean knownEntitiesApproximate, boolean knownEntitiesStale,
                          boolean confirmPreLedgerErasures, boolean cancelRequested, RerouteJob.RerouteError error) {

        public record Pinned(String stamp, Map<String, String> versions, String mode) {}

        static JobView of(RerouteJob j) {
            Pinned pinned = null;
            if (j.pinnedJson() != null) {
                PinnedRules p = PinnedRules.fromJson(j.pinnedJson());
                pinned = new Pinned(p.stamp(), p.versions(), p.mode());
            }
            return new JobView(j.id(), j.topic(), j.from(), j.to(), j.wholeTopic(), j.scope(), j.sourceTypes(),
                    j.status(), j.node(), j.createdAt(), j.startedAt(), j.finishedAt(), pinned, j.progress(),
                    j.counts(), j.knownEntitiesApproximate(), j.knownEntitiesStale(), j.confirmPreLedgerErasures(),
                    j.cancelRequested(), j.error());
        }
    }
}
