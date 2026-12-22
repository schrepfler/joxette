package com.joxette.streams;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.ReplayEngine;
import com.joxette.replay.ReplayProgress;
import com.joxette.replay.ReplaySseLauncher;
import com.joxette.replay.ReplayTargetTopics;
import com.joxette.streams.replay.ReplayClock;
import com.joxette.streams.replay.StreamReplayRequest;
import com.joxette.streams.replay.StreamReplayService;
import com.joxette.replay.ReplayOutputMode;
import com.joxette.replay.SolOutput;
import com.joxette.replay.StateFoldStrategy;
import com.joxette.replay.transform.TransformStep;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;

/**
 * CRUD endpoints for named derived stream definitions.
 *
 * <p>A stream definition is a stored, lazy query over an entity's event history.
 * Once created it can be consumed as a bounded pull query
 * ({@code GET /streams/{id}}) or a live push subscription
 * ({@code GET /streams/{id}/events}) — not yet wired in this release.
 *
 * <p>A stream with a null {@code entityId} is an entity-type stream; the entity
 * ID is supplied at consumption time as a query parameter.
 */
@Tag(name = "Streams",
     description = "CRUD for named derived stream definitions. " +
                   "Each definition stores source filters, optional SOL sequence processing, " +
                   "a transform pipeline, and an output mode under a reusable slug.")
@RestController
@RequestMapping("/streams")
public class StreamController {

    private final StreamDefinitionRepository repository;
    private final StreamReplayService replayService;
    private final ReplaySseLauncher sseLauncher;

    /** While a paced replay waits, an SSE comment goes out this often, so a gone client is noticed. */
    static final java.time.Duration SSE_HEARTBEAT = java.time.Duration.ofSeconds(15);
    private final ReplayTargetTopics targetTopics;

    public StreamController(StreamDefinitionRepository repository, StreamReplayService replayService,
                            ReplaySseLauncher sseLauncher, ReplayTargetTopics targetTopics) {
        this.repository = repository;
        this.replayService = replayService;
        this.sseLauncher = sseLauncher;
        this.targetTopics = targetTopics;
    }

    // =========================================================================
    // CRUD
    // =========================================================================

    @Operation(
        operationId = "listStreams",
        summary     = "List all stream definitions",
        description = "Returns all saved stream definitions ordered by id. " +
                      "Pass `?entity_type=<type>` to scope to a specific entity type.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "List of stream definitions",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "array", implementation = StreamDefinition.class)))
    })
    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public List<StreamDefinition> listStreams(
            @Parameter(description = "Filter by entity type", example = "order")
            @RequestParam(name = "entity_type", required = false) String entityType) {
        List<StreamDefinition> streams = entityType != null
                ? repository.listByEntityType(entityType) : repository.listAll();
        return streams.stream().map(StreamDefinition::withSolParams).toList();
    }

    @Operation(
        operationId = "createStream",
        summary     = "Create a stream definition",
        description = "Saves a new named derived stream definition. Returns HTTP 409 if the id is already taken.")
    @ApiResponses({
        @ApiResponse(responseCode = "201", description = "Stream definition created",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = StreamDefinition.class))),
        @ApiResponse(responseCode = "400", description = "Invalid request body",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "409", description = "Stream id already exists",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<StreamDefinition> createStream(
            @Valid @RequestBody CreateStreamRequest req) {
        StreamDefinition created = repository.create(
                req.id(), req.name(), req.entityType(), req.entityId(),
                req.source(), req.sol(), req.solOutput(),
                req.transform() != null ? req.transform() : List.of(),
                req.output(), req.stateFold());
        return ResponseEntity.status(201).body(created.withSolParams());
    }

    @Operation(
        operationId = "getStream",
        summary     = "Get a stream definition by id",
        description = "Returns the full stream definition.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Stream definition found",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = StreamDefinition.class))),
        @ApiResponse(responseCode = "404", description = "Stream not found",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    public StreamDefinition getStream(
            @Parameter(description = "Stream id", required = true, example = "order-lifecycle")
            @PathVariable String id) {
        return repository.findById(id)
                .map(StreamDefinition::withSolParams)
                .orElseThrow(() -> ResourceNotFoundException.stream(id));
    }

    @Operation(
        operationId = "updateStream",
        summary     = "Replace a stream definition",
        description = "Replaces the full definition of an existing stream. " +
                      "Returns HTTP 404 if the stream does not exist.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Stream definition updated",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = StreamDefinition.class))),
        @ApiResponse(responseCode = "404", description = "Stream not found",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "400", description = "Invalid request body",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PutMapping(value = "/{id}",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    public StreamDefinition updateStream(
            @Parameter(description = "Stream id", required = true, example = "order-lifecycle")
            @PathVariable String id,
            @Valid @RequestBody UpdateStreamRequest req) {
        return repository.update(
                id, req.name(), req.entityType(), req.entityId(),
                req.source(), req.sol(), req.solOutput(),
                req.transform() != null ? req.transform() : List.of(),
                req.output(), req.stateFold()).withSolParams();
    }

    @Operation(
        operationId = "deleteStream",
        summary     = "Delete a stream definition",
        description = "Permanently deletes the named stream definition.")
    @ApiResponses({
        @ApiResponse(responseCode = "204", description = "Stream definition deleted"),
        @ApiResponse(responseCode = "404", description = "Stream not found",
            content = @Content(schema = @Schema(type = "string")))
    })
    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deleteStream(
            @Parameter(description = "Stream id", required = true, example = "order-lifecycle")
            @PathVariable String id) {
        if (!repository.delete(id)) {
            throw ResourceNotFoundException.stream(id);
        }
        return ResponseEntity.noContent().build();
    }

    // =========================================================================
    // Replay to Kafka
    // =========================================================================

    @Operation(
        operationId = "replayStreamToTopic",
        summary     = "Replay a named stream into Kafka on its SOL schedule (SSE)",
        description = "Loads each entity session of the stream, reshapes it with the stream's SOL program "
                + "(bound with `params`), and produces the surviving messages at the times the SOL schedule "
                + "gives them (`pace`, else the recorded gap / `speed`) — the same schedule as the editor "
                + "preview. Per message, the stream's stored `transform` steps run first, then the request's "
                + "`transforms` (field substitutions, then restamp = replay start + the message's scheduled "
                + "offset). The entity is the request's `entityId`, else the stream's; with neither the "
                + "replay is type-wide and needs a window (`from`/`to`, else the stream's `source.from/to`) "
                + "of at most 31 days, sessions starting at their first message's offset from the earliest session start in the "
                + "window (so the first message goes out at once). Only rows of the stream's "
                + "`source.messageTypes` count, for session starts as for the sequences. "
                + "Streams `ReplayProgress` events; the last has `status: completed`. A client disconnect "
                + "cancels the replay: while the replay waits for its next message a `:heartbeat` comment is written "
                + "every 15 s, and a failed write stops it. A failure after the stream opened ends it with an "
                + "`event: error` frame (ProblemDetail payload).")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "SSE stream of ReplayProgress events",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(implementation = ReplayProgress.class))),
        @ApiResponse(responseCode = "400", description = "Stream output not `events`, solOutput not `events`, "
                + "`source.lastN`, `source.dedup` other than offset, type-wide replay without a window of at most "
                + "31 days, `speed <= 0`, an `entityId` other than the stream's, `partitionStrategy: PRESERVE` with "
                + "a source and target topic of different partition counts (ERR_VALIDATION); bad `params` "
                + "(ERR_SOL_PARAM); a stored SOL text that does not parse (ERR_SOL_PARSE)",
            content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE)),
        @ApiResponse(responseCode = "404", description = "Stream not found",
            content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE))
    })
    @PostMapping(value = "/{id}/replay-to-topic",
                 produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter replayToTopic(
            @Parameter(description = "Stream id", required = true, example = "order-lifecycle")
            @PathVariable String id,
            @Parameter(description = "Real-time multiplier for recorded gaps (a SOL `pace` is not scaled)",
                       example = "1.0")
            @RequestParam(name = "speed", defaultValue = "1.0") double speed,
            @RequestBody(required = false) StreamReplayRequest req) throws SQLException {
        StreamDefinition def = repository.findById(id)
                .orElseThrow(() -> ResourceNotFoundException.stream(id));
        StreamReplayRequest body = req != null ? req
                : new StreamReplayRequest(null, null, null, null, null, null, null, null);
        StreamReplayService.Plan plan = replayService.prepare(def, body, speed);
        targetTopics.ensureForEntity(plan.request(), def.entityType());
        targetTopics.checkPreserve(plan.request(), def.entityType());
        String target = ReplayEngine.resolveTargetTopic(plan.request(), def.entityType());
        return sseLauncher.startWithHeartbeat("stream:" + id, target,
                (heartbeat, progress) -> replayService.execute(plan,
                        ReplayClock.withHeartbeat(ReplayClock.SYSTEM, SSE_HEARTBEAT, heartbeat), progress));
    }

    @Operation(
        operationId = "estimateStreamReplay",
        summary     = "Estimate how many entities and messages a stream replay covers, and how long it takes",
        description = "Validates exactly like replay-to-topic, then counts the window (`entities`, and `messages` "
                + "= recorded rows of the stream's `source.messageTypes` before SOL, both exact) and times the first min(entities, 500) sessions by "
                + "start on the same schedule the replay uses: `sampledMatched` of the `sampledEntities` examined "
                + "would send a message, the last one `replayedMs` after the start. `sampled` is true when the "
                + "window has more than 500 entities. Target fields (`targetTopic`, `topicMappings`, "
                + "`partitionStrategy`, `transforms`) are ignored. Sends nothing.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "The estimate",
            content = @Content(schema = @Schema(implementation = StreamReplayService.ReplayEstimate.class))),
        @ApiResponse(responseCode = "400", description = "As for replay-to-topic (ERR_VALIDATION, "
                + "ERR_SOL_PARAM, ERR_SOL_PARSE)",
            content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE)),
        @ApiResponse(responseCode = "404", description = "Stream not found",
            content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE))
    })
    @PostMapping("/{id}/replay-estimate")
    public StreamReplayService.ReplayEstimate estimateReplay(
            @Parameter(description = "Stream id", required = true, example = "order-lifecycle")
            @PathVariable String id,
            @Parameter(description = "Real-time multiplier for recorded gaps", example = "1.0")
            @RequestParam(name = "speed", defaultValue = "1.0") double speed,
            @RequestBody(required = false) StreamReplayRequest req) throws SQLException {
        StreamDefinition def = repository.findById(id)
                .orElseThrow(() -> ResourceNotFoundException.stream(id));
        StreamReplayRequest body = req != null ? req
                : new StreamReplayRequest(null, null, null, null, null, null, null, null);
        return replayService.estimate(def, body, speed);
    }

    // =========================================================================
    // Request DTOs
    // =========================================================================

    /** Request body for {@code POST /streams}. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record CreateStreamRequest(

            @Schema(description = "Unique URL-safe slug for this stream, e.g. 'order-lifecycle'",
                    example = "order-lifecycle")
            @NotBlank
            @Pattern(regexp = "^[a-z][a-z0-9_-]*$",
                     message = "id must start with a lowercase letter and contain only lowercase letters, digits, hyphens, or underscores")
            String id,

            @Schema(description = "Human-readable display name", example = "Order Lifecycle")
            @NotBlank
            String name,

            @Schema(description = "Entity type this stream operates on", example = "order")
            @NotBlank
            String entityType,

            @Schema(description = "Entity ID to bind at definition time. Null = entity-type stream.",
                    example = "order-789")
            String entityId,

            @Schema(description = "Source filter options")
            StreamDefinition.SourceOptions source,

            @Schema(description = "SOL sequence-level expression. Null = no sequence processing.",
                    example = "MATCH order_created THEN payment WITHIN 24h THEN shipped")
            String sol,

            @Schema(description = "Controls SOL output when sol is non-null",
                    defaultValue = "events")
            SolOutput solOutput,

            @Schema(description = "Per-event transform pipeline steps applied after SOL")
            List<TransformStep> transform,

            @Schema(description = "Output mode: events | state", defaultValue = "events")
            ReplayOutputMode output,

            @Schema(description = "State fold strategy, only relevant when output=state",
                    name = "state_fold")
            StateFoldStrategy stateFold
    ) {}

    /** Request body for {@code PUT /streams/{id}}. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record UpdateStreamRequest(

            @Schema(description = "Updated display name", example = "Order Lifecycle v2")
            @NotBlank
            String name,

            @Schema(description = "Entity type this stream operates on", example = "order")
            @NotBlank
            String entityType,

            @Schema(description = "Entity ID to bind. Null = entity-type stream.")
            String entityId,

            @Schema(description = "Source filter options")
            StreamDefinition.SourceOptions source,

            @Schema(description = "SOL sequence-level expression")
            String sol,

            @Schema(description = "Controls SOL output when sol is non-null")
            SolOutput solOutput,

            @Schema(description = "Per-event transform pipeline steps")
            List<TransformStep> transform,

            @Schema(description = "Output mode: events | state")
            ReplayOutputMode output,

            @Schema(description = "State fold strategy, only relevant when output=state",
                    name = "state_fold")
            StateFoldStrategy stateFold
    ) {}
}
