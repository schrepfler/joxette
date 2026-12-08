package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.reconciliation.ReconciliationRun;
import com.joxette.reconciliation.ReconciliationService;
import com.joxette.reconciliation.ReconciliationStatus;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.AskPattern;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;

/**
 * REST API for compaction management.
 *
 * <pre>
 * GET  /compaction/status           current status and last run summary
 * POST /compaction/trigger          kick off a manual compaction run (async, 202)
 * GET  /compaction/history          paginated run history (newest first)
 * </pre>
 *
 * <h2>POST /compaction/trigger</h2>
 * <p>Optional JSON body:
 * <pre>
 * {
 *   "targets": ["order", "payment", "general"]
 * }
 * </pre>
 * <p>Omitting the body (or passing {@code "targets": null}) compacts all entity
 * types plus the general cassette if it is enabled.  Including {@code "general"}
 * in the targets list enables general-cassette compaction for that run regardless
 * of the {@code joxette.compaction.general.enabled} flag.
 *
 * <p>The endpoint returns {@code 202 Accepted} with the initial
 * {@link CompactionRun} record (status {@code "running"}).  Use
 * {@code GET /compaction/history} or {@code GET /compaction/status} to follow
 * progress.  Returns {@code 409 Conflict} if a compaction is already running.
 *
 * <p>Routing: in {@code pekko-management} mode the trigger goes to the compaction singleton
 * wherever it runs, or 503 when no reachable, Up member has the {@code compaction} role. In
 * {@code catalog} mode a node with the role runs it locally; a node without it forwards the
 * request to {@code joxette.compaction.trigger-endpoint} ({@link CompactionTriggerForwarder},
 * status and body relayed), or answers 503 when that is unset, unreachable, or the request was
 * already forwarded once ({@value CompactionTriggerForwarder#FORWARDED_HEADER}).
 */
@Tag(name = "Compaction",
     description = "Manage DuckLake compaction runs that merge small Parquet files to reduce read amplification.")
@RestController
@RequestMapping("/compaction")
public class CompactionController {

    private static final int DEFAULT_HISTORY_LIMIT = 20;
    private static final Duration ASK_TIMEOUT = Duration.ofSeconds(10);

    private final CompactionService   compactionService;
    private final RetentionService    retentionService;
    private final ReconciliationService reconciliationService;
    private final ActorRef<CompactionSingletonActor.CompactionCommand> compactionSingleton;
    private final ActorSystem<?>      system;
    private final JoxetteProperties   props;
    private final BackgroundTaskRegistry taskRegistry;
    private final CompactionLockManager lockManager;
    private final com.joxette.cluster.CompactionNodeAvailability compactionAvailability;
    private final CompactionTriggerForwarder triggerForwarder;

    public CompactionController(
            CompactionService compactionService,
            RetentionService retentionService,
            ReconciliationService reconciliationService,
            ActorRef<CompactionSingletonActor.CompactionCommand> compactionSingleton,
            ActorSystem<?> system,
            JoxetteProperties props,
            BackgroundTaskRegistry taskRegistry,
            CompactionLockManager lockManager,
            com.joxette.cluster.CompactionNodeAvailability compactionAvailability,
            CompactionTriggerForwarder triggerForwarder) {
        this.compactionService   = compactionService;
        this.retentionService    = retentionService;
        this.reconciliationService = reconciliationService;
        this.compactionSingleton = compactionSingleton;
        this.system              = system;
        this.props               = props;
        this.taskRegistry        = taskRegistry;
        this.lockManager         = lockManager;
        this.compactionAvailability = compactionAvailability;
        this.triggerForwarder = triggerForwarder;
    }

    // =========================================================================
    // Endpoints
    // =========================================================================

    @Operation(
        operationId = "getCompactionStatus",
        summary = "Get compaction status",
        description = "Returns the current compaction status including the most-recent run summary, " +
                      "the next scheduled cron fire time, and whether a run is currently active."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Current compaction status",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = CompactionStatus.class))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/status", produces = MediaType.APPLICATION_JSON_VALUE)
    public CompactionStatus getStatus() throws SQLException {
        return compactionService.getStatus();
    }

    /**
     * Triggers a manual compaction run asynchronously.
     *
     * <p>The run record is inserted synchronously (so the response contains a
     * valid {@code id}) and the actual work is submitted to the
     * {@code compactionTaskScheduler}.
     *
     * @param body optional; if absent all entity types are targeted
     * @return 202 with the initial run record, or 409 if already running
     */
    @Operation(
        operationId = "triggerCompaction",
        summary = "Trigger a manual compaction run",
        description = "Asynchronously starts a compaction run. The run record is inserted synchronously so the " +
                      "response contains a valid id with status `running`. " +
                      "Omitting the request body (or passing `targets: null`) compacts all entity types plus the " +
                      "general cassette if it is enabled. Including `general` in targets enables general-cassette " +
                      "compaction for that run regardless of the `joxette.compaction.general.enabled` flag."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "202", description = "Compaction run accepted; body contains the initial run record",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = CompactionRun.class),
                examples = @ExampleObject(name = "accepted", value = """
                    {
                      "id": 8,
                      "startedAt": "2024-06-01T04:00:00Z",
                      "completedAt": null,
                      "status": "running",
                      "triggeredBy": "manual",
                      "targets": ["order", "payment"],
                      "entityBucketsCompacted": 0,
                      "generalPartitionsCompacted": 0,
                      "errorMessage": null
                    }"""))),
        @ApiResponse(responseCode = "409", description = "A compaction run is already in progress",
            content = @Content(mediaType = "application/problem+json",
                schema = @Schema(type = "object"),
                examples = @ExampleObject(value = """
                    {
                      "type": "https://joxette.dev/problems/conflict",
                      "title": "Conflict",
                      "status": 409,
                      "detail": "Compaction already in progress",
                      "errorCode": "ERR_CONFLICT"
                    }"""))),
        @ApiResponse(responseCode = "503", description = "No compaction node available: in catalog clustering " +
                "mode this node lacks the `compaction` role and joxette.compaction.trigger-endpoint is unset, " +
                "unreachable or the request was already forwarded once (when set, the request is forwarded " +
                "there and its status and body are relayed); in pekko-management mode no reachable cluster " +
                "member has the role",
            content = @Content(mediaType = "application/problem+json",
                schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/trigger", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> trigger(
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Optional list of entity-type targets. Omit or set targets to null to compact all.",
                required = false,
                content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                    schema = @Schema(implementation = TriggerRequest.class),
                    examples = @ExampleObject(value = "{\"targets\": [\"order\", \"payment\"]}")))
            @Valid @RequestBody(required = false) TriggerRequest body,
            @io.swagger.v3.oas.annotations.Parameter(hidden = true)
            @RequestHeader org.springframework.http.HttpHeaders headers) {
        String forwardTo = compactionAvailability.forwardEndpoint();
        if (forwardTo != null) {
            if (headers.containsHeader(CompactionTriggerForwarder.FORWARDED_HEADER)) {
                throw new com.joxette.api.error.UpstreamUnavailableException(
                        "Compaction trigger was forwarded to a node without the 'compaction' role, which would "
                        + "forward it again (to " + CompactionTriggerForwarder.triggerUrl(forwardTo) + "). "
                        + "joxette.compaction.trigger-endpoint must point at the compaction tier, not at a "
                        + "Service that also selects other tiers.");
            }
            return triggerForwarder.forward(forwardTo, body, headers);
        }
        compactionAvailability.requireAvailableForTrigger();
        List<String> targets = (body != null) ? body.targets() : null;
        String traceparent = com.joxette.telemetry.TraceParent.current();
        CompactionSingletonActor.TriggerReply reply = AskPattern.<CompactionSingletonActor.CompactionCommand, CompactionSingletonActor.TriggerReply>ask(
                compactionSingleton,
                replyTo -> new CompactionSingletonActor.TriggerCompaction(targets, TriggerSource.MANUAL, replyTo, traceparent),
                ASK_TIMEOUT,
                system.scheduler()
        ).toCompletableFuture().join();

        return switch (reply) {
            case CompactionSingletonActor.CompactionAccepted accepted ->
                    ResponseEntity.accepted().body(accepted.run());
            case CompactionSingletonActor.CompactionBusy ignored ->
                    throw com.joxette.api.error.ConflictException.compactionAlreadyRunning();
        };
    }

    @Operation(
        operationId = "getCompactionHistory",
        summary = "Get compaction run history",
        description = "Returns the most-recent compaction runs, newest first. " +
                      "The default page size is " + DEFAULT_HISTORY_LIMIT + "."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "List of compaction runs (newest first)",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "array", implementation = CompactionRun.class))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/history", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<CompactionRun> getHistory(
            @Parameter(description = "Maximum number of runs to return (default " + DEFAULT_HISTORY_LIMIT + ")",
                       example = "20")
            @RequestParam(defaultValue = "" + DEFAULT_HISTORY_LIMIT) int limit) throws SQLException {
        return compactionService.getHistory(limit);
    }

    @Operation(
        operationId = "getCompactionConfig",
        summary = "Get effective compaction configuration",
        description = "Returns the runtime compaction settings derived from application properties: " +
                      "cron schedule, entity and general compaction thresholds."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Effective compaction configuration",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = CompactionConfig.class)))
    })
    @GetMapping(value = "/config", produces = MediaType.APPLICATION_JSON_VALUE)
    public CompactionConfig getConfig() {
        JoxetteProperties.Compaction c = props.getCompaction();
        return new CompactionConfig(
                c.getSchedule(),
                new CompactionConfig.EntityConfig(
                        c.getEntity().getLookbackDays(),
                        c.getEntity().getMinFilesPerBucket(),
                        c.getEntity().getTargetFileSizeMb()),
                new CompactionConfig.GeneralConfig(
                        c.getGeneral().isEnabled(),
                        c.getGeneral().getLookbackDays(),
                        c.getGeneral().getMinFilesPerPartition(),
                        c.getGeneral().getTargetFileSizeMb()));
    }

    @Operation(
        operationId = "getCompactionLocks",
        summary = "List active compaction distributed locks",
        description = "Returns every row currently held in the compaction_locks table — the cross-node " +
                      "mutual-exclusion mechanism CompactionService uses before running " +
                      "ducklake_merge_adjacent_files. Populated regardless of joxette.clustering.mode, " +
                      "since the lock is a catalog row, not a Pekko cluster mechanism."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Active (and any not-yet-swept stale) compaction locks",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "array", implementation = CompactionLockInfo.class))),
        @ApiResponse(responseCode = "503", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/locks", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<CompactionLockInfo> getLocks() throws SQLException {
        return lockManager.listActiveLocks();
    }

    @Operation(
        operationId = "getRetentionStatus",
        summary = "Get retention enforcement status",
        description = "Returns the current retention status including the most-recent run summary " +
                      "(with per-table row counts), the next scheduled cron fire time, and whether " +
                      "a run is currently active."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Current retention status",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = RetentionStatus.class))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/retention-status", produces = MediaType.APPLICATION_JSON_VALUE)
    public RetentionStatus getRetentionStatus() throws SQLException {
        return retentionService.getStatus();
    }

    @Operation(
        operationId = "getRetentionHistory",
        summary = "Get retention run history",
        description = "Returns the most-recent retention enforcement runs in descending chronological order."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Retention run history",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE)),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/retention-history", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<RetentionRun> getRetentionHistory(
            @RequestParam(defaultValue = "20") int limit) throws SQLException {
        return retentionService.getHistory(limit);
    }

    @Operation(
        operationId = "triggerRetention",
        summary = "Trigger a retention enforcement run",
        description = "Starts an immediate retention run asynchronously. Returns 409 if a run is already in progress."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "202", description = "Retention run started",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = RetentionRun.class))),
        @ApiResponse(responseCode = "409", description = "Retention run already in progress",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/trigger-retention", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<RetentionRun> triggerRetention() throws SQLException {
        RetentionRun run = retentionService.beginRun(TriggerSource.MANUAL);
        taskRegistry.submit("retention-manual-" + run.id(), () -> retentionService.executeRun(run.id()));
        return ResponseEntity.accepted().body(run);
    }

    @Operation(
        operationId = "getReconciliationStatus",
        summary = "Get catalog/object-storage reconciliation status",
        description = "Returns the current reconciliation status including the most-recent run summary " +
                      "(orphaned and missing file counts), the next scheduled cron fire time, and whether " +
                      "a run is currently active."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Current reconciliation status",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ReconciliationStatus.class))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/reconciliation-status", produces = MediaType.APPLICATION_JSON_VALUE)
    public ReconciliationStatus getReconciliationStatus() throws SQLException {
        return reconciliationService.getStatus();
    }

    @Operation(
        operationId = "getReconciliationHistory",
        summary = "Get reconciliation run history",
        description = "Returns the most-recent reconciliation runs in descending chronological order."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Reconciliation run history",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE)),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/reconciliation-history", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<ReconciliationRun> getReconciliationHistory(
            @RequestParam(defaultValue = "20") int limit) throws SQLException {
        return reconciliationService.getHistory(limit);
    }

    @Operation(
        operationId = "triggerReconciliation",
        summary = "Trigger a catalog/object-storage reconciliation run",
        description = "Starts an immediate reconciliation run asynchronously. Returns 409 if a run is " +
                      "already in progress on this or another instance sharing the catalog. " +
                      "`recoverOrphanedFiles` is opt-in and defaults to false; scheduled runs never set it."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "202", description = "Reconciliation run started",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ReconciliationRun.class))),
        @ApiResponse(responseCode = "409", description = "Reconciliation run already in progress",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/trigger-reconciliation", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ReconciliationRun> triggerReconciliation(
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Optional scoping/recovery options.",
                required = false,
                content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                    schema = @Schema(implementation = TriggerReconciliationRequest.class)))
            @Valid @RequestBody(required = false) TriggerReconciliationRequest body) throws SQLException {
        List<String> targets = (body != null) ? body.targets() : null;
        boolean recoverOrphanedFiles = (body != null && body.recoverOrphanedFiles() != null)
                && body.recoverOrphanedFiles();
        ReconciliationRun run = reconciliationService.beginRun(TriggerSource.MANUAL, targets, recoverOrphanedFiles);
        taskRegistry.submit("reconciliation-manual-" + run.id(),
                () -> reconciliationService.executeRun(run.id(), targets, recoverOrphanedFiles));
        return ResponseEntity.accepted().body(run);
    }

    // =========================================================================
    // Response / request types
    // =========================================================================

    @Schema(description = "Effective runtime compaction configuration derived from application properties")
    record CompactionConfig(
            @Schema(description = "Spring 6-field cron expression for the scheduled compaction run",
                    example = "0 0 3 * * *")
            String schedule,
            @Schema(description = "Entity cassette compaction settings")
            EntityConfig entity,
            @Schema(description = "General cassette compaction settings")
            GeneralConfig general) {

        @Schema(description = "Entity cassette compaction thresholds")
        record EntityConfig(
                @Schema(description = "Only merge files that entered the lake more than this many days ago; 0 = no limit", example = "1")
                int lookbackDays,
                @Schema(description = "Compact a bucket when its estimated file count exceeds this threshold", example = "10")
                int minFilesPerBucket,
                @Schema(description = "Target output Parquet file size in MB", example = "256")
                int targetFileSizeMb) {}

        @Schema(description = "General cassette compaction thresholds")
        record GeneralConfig(
                @Schema(description = "Whether general cassette compaction is enabled", example = "false")
                boolean enabled,
                @Schema(description = "Only merge files that entered the lake more than this many days ago; 0 = no limit", example = "1")
                int lookbackDays,
                @Schema(description = "Compact a partition when its estimated file count exceeds this threshold", example = "20")
                int minFilesPerPartition,
                @Schema(description = "Target output Parquet file size in MB", example = "256")
                int targetFileSizeMb) {}
    }

    @Schema(description = "Optional request body for POST /compaction/trigger",
            example = "{\"targets\": [\"order\", \"payment\"]}")
    record TriggerRequest(
            @Schema(description = "Entity-type names to compact; null or absent means all types (plus general if enabled)",
                    example = "[\"order\", \"payment\"]")
            List<String> targets) {}

    @Schema(description = "Optional request body for POST /compaction/trigger-reconciliation",
            example = "{\"targets\": [\"orders.events\", \"entity:order\"], \"recoverOrphanedFiles\": false}")
    record TriggerReconciliationRequest(
            @Schema(description = "Table scoping, reusing compaction's format: bare topic name or " +
                    "'entity:{type}'. Null or absent means every cassette table.",
                    example = "[\"orders.events\", \"entity:order\"]")
            List<String> targets,
            @Schema(description = "Whether to register orphaned files back into the catalog via " +
                    "ducklake_add_data_files. Defaults to false.", example = "false")
            Boolean recoverOrphanedFiles) {}

}
