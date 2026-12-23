package com.joxette.replay;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.InvalidPathException;
import com.jayway.jsonpath.JsonPath;
import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import jakarta.validation.Valid;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.KafkaTopicAdmin;
import com.joxette.replay.ActiveReplayTracker;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.sink.RecordSink;
import com.joxette.replay.sink.kafka.KafkaRecordSinkFactory;
import com.joxette.replay.transform.GuardedStep;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.replay.transform.TransformPipeline;
import com.joxette.replay.transform.TransformPreset;
import com.joxette.replay.transform.TransformPresetRepository;
import com.joxette.replay.transform.TransformStep;
import com.joxette.replay.transform.Predicate;
import com.joxette.replay.transform.gap.GapSelector;
import com.joxette.replay.transform.gap.MessagePattern;
import com.joxette.replay.transform.steps.AddComputedFieldStep;
import com.joxette.replay.transform.steps.ConditionalStep;
import com.joxette.replay.transform.steps.CopyToHeaderStep;
import com.joxette.replay.transform.steps.DeleteFieldStep;
import com.joxette.replay.transform.steps.FilterDropStep;
import com.joxette.replay.transform.steps.FlattenFieldStep;
import com.joxette.replay.transform.steps.GapTransformStep;
import com.joxette.replay.transform.steps.KeyFromValueStep;
import com.joxette.replay.transform.steps.MergePatchStep;
import com.joxette.replay.transform.steps.RedirectTopicStep;
import com.joxette.replay.transform.steps.RemapKeyStep;
import com.joxette.replay.transform.steps.RenameFieldStep;

import com.joxette.sol.EntityRecordAdapter;
import com.joxette.sol.SolResultMapper;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.javadsl.AskPattern;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * REST endpoints for cassette replay.
 *
 * <h2>Content negotiation</h2>
 * <p>Replay endpoints ({@code /topics/{topic}} and
 * {@code /entities/{type}/{id}}) support three response formats selected via
 * the {@code Accept} header:
 * <dl>
 *   <dt>{@code application/json} (default)</dt>
 *   <dd>Cursor-paginated JSON: {@code {"data":[…], "nextCursor":"…", "hasMore":true}}.</dd>
 *   <dt>{@code text/event-stream}</dt>
 *   <dd>Server-Sent Events. Each event carries one JSON record as its data.</dd>
 *   <dt>{@code application/x-ndjson}</dt>
 *   <dd>Newline-delimited JSON. One JSON object per line, flushed incrementally.</dd>
 * </dl>
 *
 * <h2>Scheduled replay</h2>
 * <p>All replay endpoints accept two optional scheduling parameters:
 * <ul>
 *   <li>{@code start_at} — ISO-8601 absolute timestamp at which streaming begins.</li>
 *   <li>{@code start_delay_ms} — relative delay in milliseconds before streaming begins.</li>
 * </ul>
 * At most one of the two may be specified per request.
 * <ul>
 *   <li>For {@code text/event-stream} and {@code application/x-ndjson}: the server holds
 *       the connection open and immediately sends a {@code scheduled} event/line, then waits
 *       until the start time before streaming data.</li>
 *   <li>For {@code application/json}: the server returns HTTP 202 Accepted with a
 *       {@link ScheduledReplayResponse} body containing a scheduled replay ID.</li>
 * </ul>
 *
 * <h2>Error handling</h2>
 * <p>Invalid entity-type names (must match {@code [a-z][a-z0-9_]*}) and
 * malformed cursors return HTTP 400.
 */
@Tag(name = "Cassette Replay",
     description = "Replay recorded Kafka messages stored in DuckLake. " +
                   "Replay endpoints support three response formats via the Accept header: " +
                   "application/json (cursor-paginated), text/event-stream (SSE), and application/x-ndjson (streaming). " +
                   "All replay endpoints support optional start_at / start_delay_ms parameters for scheduled delivery.")
@RestController
@RequestMapping("/cassettes")
@ConditionalOnProperty(prefix = "joxette.replay", name = "enabled", havingValue = "true", matchIfMissing = true)
public class CassetteController {

    private static final int DEFAULT_LIMIT = 100;

    private final TopicReplayService        topicService;
    private final EntityReplayService       entityService;
    private final SseReplayHandler          sseHandler;
    private final CassetteLifecycleService  lifecycle;
    private final KafkaRecordSinkFactory    sinkFactory;
    private final ScheduledReplayService    scheduledReplayService;
    private final ReplayMetadataInjector    metadataInjector;
    private final TransformPresetRepository presetRepository;
    private final JoxetteProperties         properties;
    private final ObjectMapper              objectMapper;
    private final SequenceMatchService      sequenceMatchService;
    private final SolMatchService           solMatchService;
    private final SunburstService           sunburstService;
    private final FieldSuggestionsService   fieldSuggestionsService;
    private final CassetteRecordingBus      recordingBus;
    private final KafkaTopicAdmin           kafkaTopicAdmin;
    private final ConfigRepository          configRepository;
    private final ActorRef<ReplayCoordinatorActor.Cmd> replayCoordinator;
    private final org.apache.pekko.actor.typed.ActorSystem<Void> actorSystem;
    private final java.util.concurrent.Executor        vtExecutor;
    private final StateFoldService          stateFoldService;
    private final DiffService               diffService;
    private final TimelineService           timelineService;
    private final ReplaySseLauncher         sseLauncher;
    private final ReplayTargetTopics        targetTopics;
    private final PortraitService           portraitService;
    private final com.joxette.streams.SolIndexFields solIndexFields;
    /** SOL previews the browser cancels by request id, as timeline reads ({@code POST /timeline/requests/{id}/cancel}). */
    private com.joxette.timeline.TimelineRequests timelineRequests = new com.joxette.timeline.TimelineRequests();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setTimelineRequests(com.joxette.timeline.TimelineRequests timelineRequests) {
        if (timelineRequests != null) this.timelineRequests = timelineRequests;
    }

    private com.joxette.timeline.StreamQueryExecutor solQueryExecutor;

    /** Topic SOL queries load here, off the shared connection. */
    @org.springframework.beans.factory.annotation.Autowired
    public void setSolQueryExecutor(@org.springframework.beans.factory.annotation.Qualifier("solQueryExecutor")
                                    com.joxette.timeline.StreamQueryExecutor solQueryExecutor) {
        this.solQueryExecutor = solQueryExecutor;
    }

    private com.joxette.streams.hints.SolHintsService solHintsService;

    @org.springframework.beans.factory.annotation.Autowired
    public void setSolHintsService(com.joxette.streams.hints.SolHintsService solHintsService) {
        this.solHintsService = solHintsService;
    }

    public CassetteController(
            TopicReplayService topicService,
            EntityReplayService entityService,
            SseReplayHandler sseHandler,
            CassetteLifecycleService lifecycle,
            KafkaRecordSinkFactory sinkFactory,
            ScheduledReplayService scheduledReplayService,
            ReplayMetadataInjector metadataInjector,
            TransformPresetRepository presetRepository,
            JoxetteProperties properties,
            ObjectMapper objectMapper,
            SequenceMatchService sequenceMatchService,
            SolMatchService solMatchService,
            SunburstService sunburstService,
            FieldSuggestionsService fieldSuggestionsService,
            CassetteRecordingBus recordingBus,
            KafkaTopicAdmin kafkaTopicAdmin,
            ConfigRepository configRepository,
            ActorRef<ReplayCoordinatorActor.Cmd> replayCoordinator,
            org.apache.pekko.actor.typed.ActorSystem<Void> actorSystem,
            @org.springframework.beans.factory.annotation.Qualifier("pekkoVtExecutor") java.util.concurrent.Executor vtExecutor,
            StateFoldService stateFoldService,
            DiffService diffService,
            TimelineService timelineService,
            PortraitService portraitService,
            com.joxette.streams.SolIndexFields solIndexFields) {
        this.topicService             = topicService;
        this.entityService            = entityService;
        this.sseHandler               = sseHandler;
        this.lifecycle                = lifecycle;
        this.sinkFactory              = sinkFactory;
        this.scheduledReplayService   = scheduledReplayService;
        this.metadataInjector         = metadataInjector;
        this.presetRepository         = presetRepository;
        this.properties               = properties;
        this.objectMapper             = objectMapper;
        this.sequenceMatchService     = sequenceMatchService;
        this.solMatchService          = solMatchService;
        this.sunburstService          = sunburstService;
        this.fieldSuggestionsService  = fieldSuggestionsService;
        this.recordingBus             = recordingBus;
        this.kafkaTopicAdmin          = kafkaTopicAdmin;
        this.configRepository         = configRepository;
        this.replayCoordinator        = replayCoordinator;
        this.actorSystem              = actorSystem;
        this.vtExecutor               = vtExecutor;
        this.stateFoldService         = stateFoldService;
        this.diffService              = diffService;
        this.timelineService          = timelineService;
        this.portraitService          = portraitService;
        this.solIndexFields           = solIndexFields;
        this.sseLauncher              = new ReplaySseLauncher(replayCoordinator, actorSystem, vtExecutor);
        this.targetTopics             = new ReplayTargetTopics(kafkaTopicAdmin, configRepository);
    }

    /**
     * Subscribes to the given topic for follow mode, enforcing the
     * {@code joxette.replay.follow.max-subscriptions} cap.  Called before the
     * historical drain begins so writes committing between subscribe and
     * drain-end are captured on the bus queue for later replay.
     */
    private FollowSubscription<CassetteRecord, TopicCursor> openTopicFollow(
            String topic, Order order) {
        int cap = properties.getReplay().getFollow().getMaxSubscriptions();
        if (recordingBus.activeSubscriptionCount() >= cap) {
            throw ConflictException.followCapacityReached(cap);
        }
        return FollowSubscription.forTopic(recordingBus.subscribeTopic(topic), order);
    }

    private FollowSubscription<EntityRecord, EntityCursor> openEntityFollow(
            String entityType, String entityId, Order order) {
        int cap = properties.getReplay().getFollow().getMaxSubscriptions();
        if (recordingBus.activeSubscriptionCount() >= cap) {
            throw ConflictException.followCapacityReached(cap);
        }
        return FollowSubscription.forEntity(
                recordingBus.subscribeEntity(entityType, entityId), order);
    }

    private Duration followHeartbeat() {
        return Duration.ofSeconds(properties.getReplay().getFollow().getHeartbeatSeconds());
    }

    private static void rejectFollowWithUpperBound(boolean follow, Instant to, Long offsetTo) {
        if (follow && (to != null || offsetTo != null)) {
            throw new ValidationException(
                    "follow=true is incompatible with an upper bound (to / offset_to)");
        }
    }

    private void validateLastNExclusivity(Integer lastN, Instant from, Instant to, String cursor) {
        if (lastN == null) return;
        if (from != null || to != null || cursor != null) {
            throw new ValidationException(
                    "last_n is mutually exclusive with from, to, and cursor");
        }
    }

    private void validateLastNExclusivity(Integer lastN, Instant from, Instant to) {
        validateLastNExclusivity(lastN, from, to, null);
    }

    /**
     * Builds a {@link ReplayEngine} bound to the sink for the given broker id
     * ({@code null} → default broker). Engines are cheap; the sink itself is
     * cached in the factory. The partition-count lookup delegates to
     * {@link KafkaTopicAdmin} so the engine can honour {@code PRESERVE} and
     * {@code MODULO} partition strategies without a Kafka dependency.
     */
    private ReplayEngine engineFor(String brokerId) {
        RecordSink sink = sinkFactory.forBroker(brokerId);
        return new ReplayEngine(topicService, entityService, sink,
                topic -> kafkaTopicAdmin.partitionCount(brokerId, topic));
    }

    private FlowReplayEngine flowEngineFor(String brokerId) {
        RecordSink sink = sinkFactory.forBroker(brokerId);
        return new FlowReplayEngine(topicService, entityService, sink,
                topic -> kafkaTopicAdmin.partitionCount(brokerId, topic));
    }

    /**
     * Starts a replay via {@link ReplayCoordinatorActor}, streams progress as SSE,
     * and wires {@code SseEmitter.onCompletion} → {@code CancelReplay} so that a
     * client disconnect interrupts the VT through the actor hierarchy.
     */
    private org.springframework.web.servlet.mvc.method.annotation.SseEmitter replayViaSse(
            String sourceTopic,
            String targetTopic,
            ReplayCoordinatorActor.ReplayWork work) {
        return sseLauncher.start(sourceTopic, targetTopic, work);
    }

    /**
     * Creates every effective target topic derived from {@code req} and
     * {@code sourceTopic} if it does not already exist, mirroring the source
     * partition count. For a simple single-target request this is a single
     * topic creation; for a request with {@code topicMappings} the mapped
     * target is created.
     *
     * <p>Throws {@link com.joxette.api.error.ForbiddenException} (HTTP 403) if
     * the broker credentials lack DESCRIBE or CREATE ACL.
     */
    private void ensureAllMappedTargets(ReplayToTopicRequest req, String sourceTopic) {
        String target = ReplayEngine.resolveTargetTopic(req, sourceTopic);
        if (!kafkaTopicAdmin.exists(null, target)) {
            int partitions = kafkaTopicAdmin.partitionCount(null, sourceTopic);
            kafkaTopicAdmin.createTopic(null, target, partitions, (short) 1);
        }
    }

    /**
     * Creates every effective target topic for an entity replay, one per
     * distinct resolved target across all source topics for {@code entityType}.
     * Each target is created with the max partition count across all source topics.
     */
    private void ensureAllMappedTargetsForEntity(ReplayToTopicRequest req, String entityType)
            throws java.sql.SQLException {
        targetTopics.ensureForEntity(req, entityType);
    }

    // =========================================================================
    // General cassette – topic replay
    // =========================================================================

    @Operation(
        operationId = "getTopicRecordsJson",
        summary = "Replay topic records (JSON)",
        description = "Returns a cursor-paginated page of messages recorded from the given Kafka topic. " +
                      "Supports filtering by timestamp range, partition, and Kafka offset range. " +
                      "Pass `nextCursor` from the previous response to advance to the next page. " +
                      "Use `Accept: text/event-stream` for SSE streaming or `Accept: application/x-ndjson` for NDJSON streaming. " +
                      "If `start_at` or `start_delay_ms` is provided, returns HTTP 202 with a scheduled replay ID " +
                      "instead of data."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Paginated list of cassette records",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = PagedResponse.class),
                examples = @ExampleObject(name = "page", value = """
                    {
                      "data": [
                        {
                          "topic": "orders",
                          "partition": 0,
                          "offset": 1024,
                          "timestamp": "2024-06-01T12:00:00Z",
                          "recordedAt": "2024-06-01T12:00:00.123Z",
                          "key": "b3JkZXItNDI",
                          "value": "eyJvcmRlcklkIjoiNDIiLCJzdGF0dXMiOiJwZW5kaW5nIn0",
                          "headers": [
                            {"key": "content-type", "value": "YXBwbGljYXRpb24vanNvbg"}
                          ]
                        }
                      ],
                      "nextCursor": "eyJ0cyI6IjIwMjQtMDYtMDFUMTI6MDA6MDAuMTIzWiIsIm8iOjEwMjR9",
                      "hasMore": true
                    }"""))),
        @ApiResponse(responseCode = "202", description = "Replay scheduled. Data will stream at the given start time.",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ScheduledReplayResponse.class),
                examples = @ExampleObject(name = "scheduled", value = """
                    {
                      "scheduledReplayId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
                      "scheduledAt": "2026-04-12T10:00:00Z"
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid topic, filter value, or malformed cursor",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "429", description = "Max concurrent scheduled replays reached",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/topics/{topic}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> getTopicJson(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @Parameter(description = "Include only records with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only records with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = "Filter to a single Kafka partition number")
            @RequestParam(required = false) Integer partition,
            @Parameter(description = "Include only records with Kafka offset >= this value", name = "offset_from")
            @RequestParam(name = "offset_from", required = false) Long offsetFrom,
            @Parameter(description = "Include only records with Kafka offset <= this value", name = "offset_to")
            @RequestParam(name = "offset_to",   required = false) Long offsetTo,
            @Parameter(description = "Maximum number of records to return per page (default 100)", example = "100")
            @RequestParam(defaultValue = "" + DEFAULT_LIMIT) int limit,
            @Parameter(description = "Opaque cursor from a previous response's `nextCursor` field")
            @RequestParam(required = false) String cursor,
            @Parameter(description = "URL-encoded JSON array of transform pipeline steps. " +
                                     "Mutually exclusive with transform_preset.")
            @RequestParam(required = false) String transform,
            @Parameter(description = "Name of a saved transform preset. " +
                                     "Mutually exclusive with transform.", name = "transform_preset")
            @RequestParam(name = "transform_preset", required = false) String transformPreset,
            @Parameter(description = "ISO-8601 absolute timestamp at which streaming begins (mutually exclusive with start_delay_ms)", name = "start_at")
            @RequestParam(name = "start_at", required = false) Instant startAt,
            @Parameter(description = "Relative delay in milliseconds before streaming begins (mutually exclusive with start_at)", name = "start_delay_ms")
            @RequestParam(name = "start_delay_ms", required = false) Long startDelayMs,
            @Parameter(description = "Sort direction: `asc` (oldest first, default) or `desc` (latest first).")
            @RequestParam(name = "order", defaultValue = "asc") Order order
    ) throws SQLException {
        Instant scheduledAt = resolveScheduledAt(startAt, startDelayMs);
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerTopicReplay(
                    topic, scheduledAt, from, to, partition, offsetFrom, offsetTo);
            return ResponseEntity.accepted().body(new ScheduledReplayResponse(id, scheduledAt));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        return ResponseEntity.ok(
                topicService.query(topic, from, to, partition, offsetFrom, offsetTo,
                                   limit, cursor, pipeline, replayId, order));
    }

    @Operation(
        operationId = "getTopicRecordsSse",
        summary = "Replay topic records (SSE)",
        description = "Streams all matching messages as Server-Sent Events (Accept: text/event-stream). " +
                      "Each `data:` field contains a single JSON-serialised `CassetteRecord`. " +
                      "The stream ends when all matching records have been sent. " +
                      "Supports the same time, partition, and offset filters as the JSON variant. " +
                      "If `start_at` or `start_delay_ms` is provided, the server first sends a " +
                      "`scheduled` event with `{\"id\":\"…\",\"scheduledAt\":\"…\"}`, then waits " +
                      "until the start time before streaming data. If cancelled before the start time, " +
                      "a `cancelled` event is sent."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Server-Sent Event stream of cassette records",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(type = "string",
                    description = "Each SSE event: `data: {CassetteRecord JSON}\\n\\n`. " +
                                  "When scheduled: first event is `event: scheduled\\ndata: {\"id\":\"…\",\"scheduledAt\":\"…\"}\\n\\n`"),
                examples = @ExampleObject(name = "event", value =
                    "data: {\"topic\":\"orders\",\"partition\":0,\"offset\":1024," +
                          "\"timestamp\":\"2024-06-01T12:00:00Z\"," +
                          "\"recordedAt\":\"2024-06-01T12:00:00.123Z\"," +
                          "\"key\":\"b3JkZXItNDI\",\"value\":\"eyJvcmRlcklkIjoiNDIifQ\"}\n\n"))),
        @ApiResponse(responseCode = "400", description = "Invalid topic or filter value",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "429", description = "Max concurrent scheduled replays reached",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/topics/{topic}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter getTopicSse(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @Parameter(description = "Include only records with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only records with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = "Filter to a single Kafka partition number")
            @RequestParam(required = false) Integer partition,
            @Parameter(description = "Include only records with Kafka offset >= this value", name = "offset_from")
            @RequestParam(name = "offset_from", required = false) Long offsetFrom,
            @Parameter(description = "Include only records with Kafka offset <= this value", name = "offset_to")
            @RequestParam(name = "offset_to",   required = false) Long offsetTo,
            @Parameter(description = "URL-encoded JSON array of transform pipeline steps. " +
                                     "Mutually exclusive with transform_preset.")
            @RequestParam(required = false) String transform,
            @Parameter(description = "Name of a saved transform preset. " +
                                     "Mutually exclusive with transform.", name = "transform_preset")
            @RequestParam(name = "transform_preset", required = false) String transformPreset,
            @Parameter(description = "ISO-8601 absolute timestamp at which streaming begins (mutually exclusive with start_delay_ms)", name = "start_at")
            @RequestParam(name = "start_at", required = false) Instant startAt,
            @Parameter(description = "Relative delay in milliseconds before streaming begins (mutually exclusive with start_at)", name = "start_delay_ms")
            @RequestParam(name = "start_delay_ms", required = false) Long startDelayMs,
            @Parameter(description = "When true, stream stays open after the historical drain and delivers " +
                                     "live records as they are recorded. Incompatible with `to` / `offset_to`.")
            @RequestParam(name = "follow", defaultValue = "false") boolean follow,
            @Parameter(description = "Sort direction: `asc` (oldest first, default) or `desc` (latest first).")
            @RequestParam(name = "order", defaultValue = "asc") Order order
    ) {
        rejectFollowWithUpperBound(follow, to, offsetTo);
        Instant scheduledAt = resolveScheduledAt(startAt, startDelayMs);
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerTopicReplay(
                    topic, scheduledAt, from, to, partition, offsetFrom, offsetTo);
            return sseHandler.<CassetteRecord>streamSseScheduled(id, scheduledAt, scheduledReplayService,
                    sink -> topicService.streamAll(topic, from, to, partition, offsetFrom, offsetTo, sink));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);

        if (follow) {
            // Subscribe BEFORE starting the historical drain so any batch that
            // commits while the drain is running is captured for the live tail.
            FollowSubscription<CassetteRecord, TopicCursor> sub = openTopicFollow(topic, order);
            return sseHandler.<CassetteRecord>streamSseFollow(
                    followHeartbeat(),
                    sub::close,
                    (sink, hooks) -> topicService.streamAll(
                            topic, from, null, partition, offsetFrom, null,
                            sink, pipeline, replayId, order, sub, hooks));
        }

        String preambleName = userSteps.isEmpty() ? null : "transform";
        String preambleData = userSteps.isEmpty() ? null : buildTransformEventJson(userSteps, transformPreset);
        return sseHandler.<CassetteRecord>streamSse(preambleName, preambleData,
                sink -> topicService.streamAll(topic, from, to, partition, offsetFrom, offsetTo,
                                               sink, pipeline, replayId, order));
    }

    @Operation(
        operationId = "getTopicRecordsNdjson",
        summary = "Replay topic records (NDJSON)",
        description = "Streams all matching messages as newline-delimited JSON (Accept: application/x-ndjson). " +
                      "Each line is a complete JSON-serialised `CassetteRecord`, flushed incrementally. " +
                      "Supports the same time, partition, and offset filters as the JSON variant. " +
                      "If `start_at` or `start_delay_ms` is provided, the first line written is " +
                      "`{\"event\":\"scheduled\",\"id\":\"…\",\"scheduledAt\":\"…\"}` and the stream " +
                      "waits until the start time before data lines begin."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "NDJSON stream of cassette records",
            content = @Content(mediaType = "application/x-ndjson",
                schema = @Schema(type = "string",
                    description = "One JSON object per line: `{CassetteRecord}\\n`"),
                examples = @ExampleObject(name = "line", value =
                    "{\"topic\":\"orders\",\"partition\":0,\"offset\":1024," +
                     "\"timestamp\":\"2024-06-01T12:00:00Z\"," +
                     "\"recordedAt\":\"2024-06-01T12:00:00.123Z\"," +
                     "\"key\":\"b3JkZXItNDI\",\"value\":\"eyJvcmRlcklkIjoiNDIifQ\"}"))),
        @ApiResponse(responseCode = "400", description = "Invalid topic or filter value",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "429", description = "Max concurrent scheduled replays reached",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/topics/{topic}", produces = "application/x-ndjson")
    public ResponseEntity<StreamingResponseBody> getTopicNdjson(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @Parameter(description = "Include only records with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only records with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = "Filter to a single Kafka partition number")
            @RequestParam(required = false) Integer partition,
            @Parameter(description = "Include only records with Kafka offset >= this value", name = "offset_from")
            @RequestParam(name = "offset_from", required = false) Long offsetFrom,
            @Parameter(description = "Include only records with Kafka offset <= this value", name = "offset_to")
            @RequestParam(name = "offset_to",   required = false) Long offsetTo,
            @Parameter(description = "URL-encoded JSON array of transform pipeline steps. " +
                                     "Mutually exclusive with transform_preset.")
            @RequestParam(required = false) String transform,
            @Parameter(description = "Name of a saved transform preset. " +
                                     "Mutually exclusive with transform.", name = "transform_preset")
            @RequestParam(name = "transform_preset", required = false) String transformPreset,
            @Parameter(description = "ISO-8601 absolute timestamp at which streaming begins (mutually exclusive with start_delay_ms)", name = "start_at")
            @RequestParam(name = "start_at", required = false) Instant startAt,
            @Parameter(description = "Relative delay in milliseconds before streaming begins (mutually exclusive with start_at)", name = "start_delay_ms")
            @RequestParam(name = "start_delay_ms", required = false) Long startDelayMs,
            @Parameter(description = "When true, stream stays open after the historical drain and delivers " +
                                     "live records as they are recorded. Incompatible with `to` / `offset_to`.")
            @RequestParam(name = "follow", defaultValue = "false") boolean follow,
            @Parameter(description = "Sort direction: `asc` (oldest first, default) or `desc` (latest first).")
            @RequestParam(name = "order", defaultValue = "asc") Order order
    ) {
        rejectFollowWithUpperBound(follow, to, offsetTo);
        Instant scheduledAt = resolveScheduledAt(startAt, startDelayMs);
        StreamingResponseBody body;
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerTopicReplay(
                    topic, scheduledAt, from, to, partition, offsetFrom, offsetTo);
            body = sseHandler.<CassetteRecord>streamNdjsonScheduled(id, scheduledAt, scheduledReplayService,
                    sink -> topicService.streamAll(topic, from, to, partition, offsetFrom, offsetTo, sink));
        } else if (follow) {
            String replayId = newReplayId();
            List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
            TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
            FollowSubscription<CassetteRecord, TopicCursor> sub = openTopicFollow(topic, order);
            body = sseHandler.<CassetteRecord>streamNdjsonFollow(
                    followHeartbeat(),
                    sub::close,
                    (sink, hooks) -> topicService.streamAll(
                            topic, from, null, partition, offsetFrom, null,
                            sink, pipeline, replayId, order, sub, hooks));
        } else {
            String replayId = newReplayId();
            List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
            TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
            String preamble = userSteps.isEmpty() ? null : buildTransformNdjsonLine(userSteps, transformPreset);
            body = sseHandler.<CassetteRecord>streamNdjson(preamble,
                    sink -> topicService.streamAll(topic, from, to, partition, offsetFrom, offsetTo,
                                                   sink, pipeline, replayId, order));
        }
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .body(body);
    }

    // =========================================================================
    // Known-entity list & search
    // =========================================================================

    @Operation(
        operationId = "listEntities",
        summary = "List known entities",
        description = "Returns a cursor-paginated list of entity IDs registered under the given entity type, " +
                      "ordered by entity ID ascending."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Paginated list of known entities",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = PagedResponse.class),
                examples = @ExampleObject(name = "page", value = """
                    {
                      "data": [
                        {
                          "entityType": "customer",
                          "entityId": "cust-001",
                          "entityBucket": 3,
                          "firstSeen": "2024-01-10T08:00:00Z",
                          "lastSeen": "2024-06-01T12:00:00Z"
                        }
                      ],
                      "nextCursor": "Y3VzdC0wMDE",
                      "hasMore": true
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}", produces = MediaType.APPLICATION_JSON_VALUE)
    public PagedResponse<EntityInfo> listEntities(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Maximum number of entities to return per page (default 100)", example = "100")
            @RequestParam(defaultValue = "" + DEFAULT_LIMIT) int limit,
            @Parameter(description = "Opaque cursor from a previous response's `nextCursor` field")
            @RequestParam(required = false) String cursor,
            @Parameter(description = "Sort order: id (alphabetical, default), lastActive (most recently seen first), mostMessages (highest message count first)")
            @RequestParam(defaultValue = "id") EntityReplayService.EntitySortBy sortBy
    ) throws SQLException {
        return entityService.listEntities(entityType, limit, cursor, sortBy);
    }

    @Operation(
        operationId = "searchEntities",
        summary = "Search entities by ID",
        description = "Returns entities whose ID contains the query string `q` (case-insensitive, substring match). " +
                      "Results are cursor-paginated and ordered by entity ID ascending."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Paginated search results",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = PagedResponse.class),
                examples = @ExampleObject(name = "results", value = """
                    {
                      "data": [
                        {
                          "entityType": "customer",
                          "entityId": "cust-042",
                          "entityBucket": 5,
                          "firstSeen": "2024-03-01T09:15:00Z",
                          "lastSeen": "2024-06-01T11:45:00Z"
                        }
                      ],
                      "hasMore": false
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/search", produces = MediaType.APPLICATION_JSON_VALUE)
    public PagedResponse<EntityInfo> searchEntities(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Substring to match against entity IDs (case-insensitive)", example = "cust-04")
            @RequestParam(defaultValue = "") String q,
            @Parameter(description = "Maximum number of results to return per page (default 100)", example = "100")
            @RequestParam(defaultValue = "" + DEFAULT_LIMIT) int limit,
            @Parameter(description = "Opaque cursor from a previous response's `nextCursor` field")
            @RequestParam(required = false) String cursor,
            @Parameter(description = "Sort order: id (alphabetical, default), lastActive (most recently seen first), mostMessages (highest message count first)")
            @RequestParam(defaultValue = "id") EntityReplayService.EntitySortBy sortBy
    ) throws SQLException {
        return entityService.searchEntities(entityType, q, limit, cursor, sortBy);
    }

    // =========================================================================
    // Entity event replay
    // =========================================================================

    @Operation(
        operationId = "getEntityRecordsJson",
        summary = "Replay entity events (JSON)",
        description = "Returns a cursor-paginated page of deduplicated events for the given entity from its entity cassette. " +
                      "Supports filtering by timestamp range. " +
                      "Use `Accept: text/event-stream` for SSE streaming or `Accept: application/x-ndjson` for NDJSON streaming. " +
                      "If `start_at` or `start_delay_ms` is provided, returns HTTP 202 with a scheduled replay ID " +
                      "instead of data."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Paginated list of entity event records",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = PagedResponse.class),
                examples = @ExampleObject(name = "page", value = """
                    {
                      "data": [
                        {
                          "entityId": "cust-042",
                          "entityBucket": 5,
                          "topic": "customer-events",
                          "partition": 1,
                          "offset": 8800,
                          "timestamp": "2024-06-01T10:00:00Z",
                          "recordedAt": "2024-06-01T10:00:00.456Z",
                          "key": "Y3VzdC0wNDI",
                          "value": "eyJldmVudCI6InVwZGF0ZWQiLCJlbWFpbCI6InRlc3RAZXhhbXBsZS5jb20ifQ",
                          "headers": []
                        }
                      ],
                      "nextCursor": "eyJ0cyI6IjIwMjQtMDYtMDFUMTA6MDA6MDAuNDU2WiIsIm8iOjg4MDB9",
                      "hasMore": false
                    }"""))),
        @ApiResponse(responseCode = "202", description = "Replay scheduled. Data will stream at the given start time.",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ScheduledReplayResponse.class),
                examples = @ExampleObject(name = "scheduled", value = """
                    {
                      "scheduledReplayId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
                      "scheduledAt": "2026-04-12T10:00:00Z"
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type or malformed cursor",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "429", description = "Max concurrent scheduled replays reached",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/{entityId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> getEntityJson(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @Parameter(description = "Include only events with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only events with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = "Maximum number of events to return per page (default 100)", example = "100")
            @RequestParam(defaultValue = "" + DEFAULT_LIMIT) int limit,
            @Parameter(description = "Opaque cursor from a previous response's `nextCursor` field")
            @RequestParam(required = false) String cursor,
            @Parameter(description = "URL-encoded JSON array of transform pipeline steps. " +
                                     "Mutually exclusive with transform_preset.")
            @RequestParam(required = false) String transform,
            @Parameter(description = "Name of a saved transform preset. " +
                                     "Mutually exclusive with transform.", name = "transform_preset")
            @RequestParam(name = "transform_preset", required = false) String transformPreset,
            @Parameter(description = "ISO-8601 absolute timestamp at which streaming begins (mutually exclusive with start_delay_ms)", name = "start_at")
            @RequestParam(name = "start_at", required = false) Instant startAt,
            @Parameter(description = "Relative delay in milliseconds before streaming begins (mutually exclusive with start_at)", name = "start_delay_ms")
            @RequestParam(name = "start_delay_ms", required = false) Long startDelayMs,
            @Parameter(description = "Sort direction: `asc` (oldest first, default) or `desc` (latest first).")
            @RequestParam(name = "order", defaultValue = "asc") Order order,
            @Parameter(description = "Restrict to events whose message_type label matches one of these " +
                                     "comma-separated values. Maps to SQL `WHERE message_type IN (...)`. " +
                                     "Empty means no restriction.",
                       name = "message_types")
            @RequestParam(name = "message_types", required = false) List<String> messageTypes,
            @Parameter(description = "SOL (Sequence Operations Language) query to run over the entity's full " +
                                     "event sequence. When present the full sequence is loaded and processed " +
                                     "before pagination. Mutually exclusive with cursor-based paging.")
            @RequestParam(name = "sol", required = false) String sol,
            @Parameter(description = "Controls what is returned when `sol` is present: " +
                                     "`events` (default) = only events surviving the pipeline; " +
                                     "`annotated` = all events with SOL tag headers injected; " +
                                     "`summary` = match metadata only, no events.",
                       name = "sol_output")
            @RequestParam(name = "sol_output", defaultValue = "events") SolOutput solOutput,
            @Parameter(description = "Return only the last N events (tail window). " +
                                     "Mutually exclusive with from, to, and cursor.",
                       name = "last_n")
            @RequestParam(name = "last_n", required = false) Integer lastN,
            @Parameter(description = "Deduplication policy: offset (default), value, or none.",
                       name = "dedup")
            @RequestParam(name = "dedup", required = false) DedupPolicy dedup,
            @Parameter(description = "Output mode: `events` (default) = stream of EntityRecord; " +
                                     "`state` = fold into a single current-state JSON object.",
                       name = "output")
            @RequestParam(name = "output", defaultValue = "events") ReplayOutputMode output,
            @Parameter(description = "State fold strategy, only relevant when output=state: " +
                                     "merge_patch (default), last_value, or last_per_topic.",
                       name = "state_fold")
            @RequestParam(name = "state_fold", required = false) StateFoldStrategy stateFold,
            @Parameter(description = "Response shape: `events` (default) = paginated EntityRecord array; " +
                                     "`timeline` = events grouped into time buckets; " +
                                     "`portrait` = compact summary.",
                       name = "response_format")
            @RequestParam(name = "response_format", defaultValue = "events") ResponseFormat responseFormat,
            @Parameter(description = "Bucket granularity for response_format=timeline. " +
                                     "Auto-selected when absent: minute (<1h), hour (<7d), day (≥7d).",
                       name = "timeline_bucket")
            @RequestParam(name = "timeline_bucket", required = false) TimelineBucket timelineBucket
    ) throws SQLException {
        validateLastNExclusivity(lastN, from, to, cursor);
        Instant scheduledAt = resolveScheduledAt(startAt, startDelayMs);
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerEntityReplay(
                    entityType, entityId, scheduledAt, from, to);
            return ResponseEntity.accepted().body(new ScheduledReplayResponse(id, scheduledAt));
        }
        if (sol != null) {
            SolProcessed processed = applySol(entityType, entityId, sol, solOutput, from, to);
            if (solOutput == SolOutput.SUMMARY) {
                return ResponseEntity.ok(processed.summary());
            }
            return ResponseEntity.ok(new PagedResponse<>(processed.records(), null, false, null, processed.summary()));
        }
        if (output == ReplayOutputMode.STATE) {
            return ResponseEntity.ok(applyStateFold(entityType, entityId, from, to,
                    messageTypes, lastN, dedup, stateFold));
        }
        if (output == ReplayOutputMode.DIFF) {
            return ResponseEntity.ok(applyDiff(entityType, entityId, from, to,
                    messageTypes, lastN, dedup));
        }
        if (responseFormat == ResponseFormat.TIMELINE) {
            List<EntityRecord> records = loadAllRecords(entityType, entityId, from, to, messageTypes, lastN, dedup);
            return ResponseEntity.ok(timelineService.timeline(entityType, entityId, records, timelineBucket));
        }
        if (responseFormat == ResponseFormat.PORTRAIT) {
            List<EntityRecord> records = loadAllRecords(entityType, entityId, from, to, messageTypes, lastN, dedup);
            StateFoldService.StateResult state = output == ReplayOutputMode.STATE
                    ? stateFoldService.fold(records, stateFold) : null;
            return ResponseEntity.ok(portraitService.portrait(entityType, entityId, records, state));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        return ResponseEntity.ok(
                entityService.queryEntityEvents(entityType, entityId, from, to,
                                                limit, cursor, pipeline, replayId, order, messageTypes,
                                                lastN, dedup));
    }

    @Operation(
        operationId = "getEntityRecordsSse",
        summary = "Replay entity events (SSE)",
        description = "Streams all deduplicated events for the given entity as Server-Sent Events " +
                      "(Accept: text/event-stream). Each `data:` field contains a single JSON-serialised `EntityRecord`. " +
                      "Supports the same timestamp filters as the JSON variant. " +
                      "If `start_at` or `start_delay_ms` is provided, the server first sends a " +
                      "`scheduled` event with `{\"id\":\"…\",\"scheduledAt\":\"…\"}` and waits before streaming."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Server-Sent Event stream of entity records",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(type = "string",
                    description = "Each SSE event: `data: {EntityRecord JSON}\\n\\n`. " +
                                  "When scheduled: first event is `event: scheduled\\ndata: {\"id\":\"…\",\"scheduledAt\":\"…\"}\\n\\n`"),
                examples = @ExampleObject(name = "event", value =
                    "data: {\"entityId\":\"cust-042\",\"entityBucket\":5,\"topic\":\"customer-events\"," +
                          "\"partition\":1,\"offset\":8800," +
                          "\"timestamp\":\"2024-06-01T10:00:00Z\"," +
                          "\"recordedAt\":\"2024-06-01T10:00:00.456Z\"," +
                          "\"key\":\"Y3VzdC0wNDI\",\"value\":\"eyJldmVudCI6InVwZGF0ZWQifQ\"}\n\n"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "429", description = "Max concurrent scheduled replays reached",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/{entityId}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter getEntitySse(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @Parameter(description = "Include only events with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only events with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = "URL-encoded JSON array of transform pipeline steps. " +
                                     "Mutually exclusive with transform_preset.")
            @RequestParam(required = false) String transform,
            @Parameter(description = "Name of a saved transform preset. " +
                                     "Mutually exclusive with transform.", name = "transform_preset")
            @RequestParam(name = "transform_preset", required = false) String transformPreset,
            @Parameter(description = "ISO-8601 absolute timestamp at which streaming begins (mutually exclusive with start_delay_ms)", name = "start_at")
            @RequestParam(name = "start_at", required = false) Instant startAt,
            @Parameter(description = "Relative delay in milliseconds before streaming begins (mutually exclusive with start_at)", name = "start_delay_ms")
            @RequestParam(name = "start_delay_ms", required = false) Long startDelayMs,
            @Parameter(description = "When true, stream stays open after the historical drain and delivers " +
                                     "live records as they are recorded. Incompatible with `to`.")
            @RequestParam(name = "follow", defaultValue = "false") boolean follow,
            @Parameter(description = "Sort direction: `asc` (oldest first, default) or `desc` (latest first).")
            @RequestParam(name = "order", defaultValue = "asc") Order order,
            @Parameter(description = "Restrict to events whose message_type label matches one of these values.",
                       name = "message_types")
            @RequestParam(name = "message_types", required = false) List<String> messageTypes,
            @Parameter(description = "SOL query to run over the entity's full event sequence. " +
                                     "Incompatible with `follow`.")
            @RequestParam(name = "sol", required = false) String sol,
            @Parameter(description = "Controls SOL output: `events`, `annotated`, or `summary`.",
                       name = "sol_output")
            @RequestParam(name = "sol_output", defaultValue = "events") SolOutput solOutput,
            @Parameter(description = "Return only the last N events (tail window). " +
                                     "Mutually exclusive with from, to, and cursor. Incompatible with follow.",
                       name = "last_n")
            @RequestParam(name = "last_n", required = false) Integer lastN,
            @Parameter(description = "Deduplication policy: offset (default), value, or none.",
                       name = "dedup")
            @RequestParam(name = "dedup", required = false) DedupPolicy dedup,
            @Parameter(description = "Output mode: events (default) or state.",
                       name = "output")
            @RequestParam(name = "output", defaultValue = "events") ReplayOutputMode output,
            @Parameter(description = "State fold strategy, only relevant when output=state.",
                       name = "state_fold")
            @RequestParam(name = "state_fold", required = false) StateFoldStrategy stateFold
    ) throws SQLException {
        validateLastNExclusivity(lastN, from, to);
        rejectFollowWithUpperBound(follow, to, null);
        if (sol != null && follow) {
            throw new com.joxette.api.error.ValidationException("sol and follow are mutually exclusive");
        }
        Instant scheduledAt = resolveScheduledAt(startAt, startDelayMs);
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerEntityReplay(
                    entityType, entityId, scheduledAt, from, to);
            return sseHandler.<EntityRecord>streamSseScheduled(id, scheduledAt, scheduledReplayService,
                    sink -> entityService.streamEntityEvents(entityType, entityId, from, to, sink));
        }
        if (sol != null) {
            SolProcessed processed = applySol(entityType, entityId, sol, solOutput, from, to);
            String summaryJson = toJson(processed.summary());
            List<EntityRecord> solRecords = processed.records();
            return sseHandler.<EntityRecord>streamSse("sol_summary", summaryJson,
                    sink -> solRecords.forEach(sink));
        }
        if (output == ReplayOutputMode.STATE) {
            StateFoldService.StateResult result = applyStateFold(
                    entityType, entityId, from, to, messageTypes, lastN, dedup, stateFold);
            // For SSE: emit a single "state" event then close
            return sseHandler.<EntityRecord>streamSse("state", toJson(result), sink -> {});
        }
        if (output == ReplayOutputMode.DIFF) {
            List<DiffRecord> diffs = applyDiff(entityType, entityId, from, to,
                    messageTypes, lastN, dedup);
            return sseHandler.<DiffRecord>streamSse(null, null, sink -> diffs.forEach(sink));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);

        if (follow) {
            FollowSubscription<EntityRecord, EntityCursor> sub = openEntityFollow(entityType, entityId, order);
            return sseHandler.<EntityRecord>streamSseFollow(
                    followHeartbeat(),
                    sub::close,
                    (sink, hooks) -> entityService.streamEntityEvents(
                            entityType, entityId, from, null,
                            sink, pipeline, replayId, order, sub, hooks, messageTypes));
        }

        // last_n: eagerly query the tail window, then stream the results
        if (lastN != null) {
            List<EntityRecord> tail = entityService.queryEntityEvents(
                    entityType, entityId, null, null, lastN, null,
                    pipeline, replayId, order, messageTypes, lastN, dedup).data();
            return sseHandler.<EntityRecord>streamSse(null, null, sink -> tail.forEach(sink));
        }

        String preambleName = userSteps.isEmpty() ? null : "transform";
        String preambleData = userSteps.isEmpty() ? null : buildTransformEventJson(userSteps, transformPreset);
        return sseHandler.<EntityRecord>streamSse(preambleName, preambleData,
                sink -> entityService.streamEntityEvents(entityType, entityId, from, to,
                                                        sink, pipeline, replayId, order, null, null, messageTypes));
    }

    @Operation(
        operationId = "getEntityRecordsNdjson",
        summary = "Replay entity events (NDJSON)",
        description = "Streams all deduplicated events for the given entity as newline-delimited JSON " +
                      "(Accept: application/x-ndjson). Each line is a complete JSON-serialised `EntityRecord`, " +
                      "flushed incrementally. Supports the same timestamp filters as the JSON variant. " +
                      "If `start_at` or `start_delay_ms` is provided, the first line written is " +
                      "`{\"event\":\"scheduled\",\"id\":\"…\",\"scheduledAt\":\"…\"}` and the stream " +
                      "waits until the start time before data lines begin."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "NDJSON stream of entity records",
            content = @Content(mediaType = "application/x-ndjson",
                schema = @Schema(type = "string",
                    description = "One JSON object per line: `{EntityRecord}\\n`"),
                examples = @ExampleObject(name = "line", value =
                    "{\"entityId\":\"cust-042\",\"entityBucket\":5,\"topic\":\"customer-events\"," +
                     "\"partition\":1,\"offset\":8800," +
                     "\"timestamp\":\"2024-06-01T10:00:00Z\"," +
                     "\"recordedAt\":\"2024-06-01T10:00:00.456Z\"," +
                     "\"key\":\"Y3VzdC0wNDI\",\"value\":\"eyJldmVudCI6InVwZGF0ZWQifQ\"}"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "429", description = "Max concurrent scheduled replays reached",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/{entityId}", produces = "application/x-ndjson")
    public ResponseEntity<StreamingResponseBody> getEntityNdjson(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @Parameter(description = "Include only events with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only events with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = "URL-encoded JSON array of transform pipeline steps. " +
                                     "Mutually exclusive with transform_preset.")
            @RequestParam(required = false) String transform,
            @Parameter(description = "Name of a saved transform preset. " +
                                     "Mutually exclusive with transform.", name = "transform_preset")
            @RequestParam(name = "transform_preset", required = false) String transformPreset,
            @Parameter(description = "ISO-8601 absolute timestamp at which streaming begins (mutually exclusive with start_delay_ms)", name = "start_at")
            @RequestParam(name = "start_at", required = false) Instant startAt,
            @Parameter(description = "Relative delay in milliseconds before streaming begins (mutually exclusive with start_at)", name = "start_delay_ms")
            @RequestParam(name = "start_delay_ms", required = false) Long startDelayMs,
            @Parameter(description = "When true, stream stays open after the historical drain and delivers " +
                                     "live records as they are recorded. Incompatible with `to`.")
            @RequestParam(name = "follow", defaultValue = "false") boolean follow,
            @Parameter(description = "Sort direction: `asc` (oldest first, default) or `desc` (latest first).")
            @RequestParam(name = "order", defaultValue = "asc") Order order,
            @Parameter(description = "Restrict to events whose message_type label matches one of these values.",
                       name = "message_types")
            @RequestParam(name = "message_types", required = false) List<String> messageTypes,
            @Parameter(description = "SOL query to run over the entity's full event sequence. " +
                                     "Incompatible with `follow`.")
            @RequestParam(name = "sol", required = false) String sol,
            @Parameter(description = "Controls SOL output: `events`, `annotated`, or `summary`.",
                       name = "sol_output")
            @RequestParam(name = "sol_output", defaultValue = "events") SolOutput solOutput,
            @Parameter(description = "Return only the last N events (tail window). " +
                                     "Mutually exclusive with from, to, and cursor. Incompatible with follow.",
                       name = "last_n")
            @RequestParam(name = "last_n", required = false) Integer lastN,
            @Parameter(description = "Deduplication policy: offset (default), value, or none.",
                       name = "dedup")
            @RequestParam(name = "dedup", required = false) DedupPolicy dedup,
            @Parameter(description = "Output mode: events (default) or state.",
                       name = "output")
            @RequestParam(name = "output", defaultValue = "events") ReplayOutputMode output,
            @Parameter(description = "State fold strategy, only relevant when output=state.",
                       name = "state_fold")
            @RequestParam(name = "state_fold", required = false) StateFoldStrategy stateFold
    ) throws SQLException {
        validateLastNExclusivity(lastN, from, to);
        rejectFollowWithUpperBound(follow, to, null);
        if (sol != null && follow) {
            throw new com.joxette.api.error.ValidationException("sol and follow are mutually exclusive");
        }
        Instant scheduledAt = resolveScheduledAt(startAt, startDelayMs);
        StreamingResponseBody body;
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerEntityReplay(
                    entityType, entityId, scheduledAt, from, to);
            body = sseHandler.<EntityRecord>streamNdjsonScheduled(id, scheduledAt, scheduledReplayService,
                    sink -> entityService.streamEntityEvents(entityType, entityId, from, to, sink));
        } else if (sol != null) {
            SolProcessed processed = applySol(entityType, entityId, sol, solOutput, from, to);
            String preamble = "{\"_sol_summary\":" + toJson(processed.summary()) + "}";
            List<EntityRecord> solRecords = processed.records();
            body = sseHandler.<EntityRecord>streamNdjson(preamble, sink -> solRecords.forEach(sink));
        } else if (output == ReplayOutputMode.STATE) {
            StateFoldService.StateResult result = applyStateFold(
                    entityType, entityId, from, to, messageTypes, lastN, dedup, stateFold);
            body = sseHandler.<EntityRecord>streamNdjson(toJson(result), sink -> {});
        } else if (output == ReplayOutputMode.DIFF) {
            List<DiffRecord> diffs = applyDiff(entityType, entityId, from, to,
                    messageTypes, lastN, dedup);
            body = sseHandler.<DiffRecord>streamNdjson(null, sink -> diffs.forEach(sink));
        } else if (follow) {
            String replayId = newReplayId();
            List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
            TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
            FollowSubscription<EntityRecord, EntityCursor> sub = openEntityFollow(entityType, entityId, order);
            body = sseHandler.<EntityRecord>streamNdjsonFollow(
                    followHeartbeat(),
                    sub::close,
                    (sink, hooks) -> entityService.streamEntityEvents(
                            entityType, entityId, from, null,
                            sink, pipeline, replayId, order, sub, hooks, messageTypes));
        } else if (lastN != null) {
            String replayId = newReplayId();
            List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
            TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
            List<EntityRecord> tail = entityService.queryEntityEvents(
                    entityType, entityId, null, null, lastN, null,
                    pipeline, replayId, order, messageTypes, lastN, dedup).data();
            body = sseHandler.<EntityRecord>streamNdjson(null, sink -> tail.forEach(sink));
        } else {
            String replayId = newReplayId();
            List<TransformStep> userSteps = resolveTransformSteps(transform, transformPreset);
            TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
            String preamble = userSteps.isEmpty() ? null : buildTransformNdjsonLine(userSteps, transformPreset);
            body = sseHandler.<EntityRecord>streamNdjson(preamble,
                    sink -> entityService.streamEntityEvents(entityType, entityId, from, to,
                                                            sink, pipeline, replayId, order, null, null, messageTypes));
        }
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .body(body);
    }

    // =========================================================================
    // Entity stats
    // =========================================================================

    @Operation(
        operationId = "getEntityStats",
        summary = "Entity event statistics",
        description = "Returns aggregate statistics for the given entity: total deduplicated message count, " +
                      "first/last message timestamps, first/last seen timestamps from the entity registry, " +
                      "and a per-source-topic message count breakdown."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Entity statistics",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = EntityStats.class),
                examples = @ExampleObject(name = "stats", value = """
                    {
                      "entityType": "customer",
                      "entityId": "cust-042",
                      "messageCount": 17,
                      "firstMessage": "2024-01-15T09:00:00Z",
                      "lastMessage": "2024-06-01T10:00:00Z",
                      "firstSeen": "2024-01-15T09:00:01Z",
                      "lastSeen": "2024-06-01T10:00:01Z",
                      "countByTopic": {
                        "customer-events": 12,
                        "customer-orders": 5
                      }
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/{entityId}/stats",
                produces = MediaType.APPLICATION_JSON_VALUE)
    public EntityStats getEntityStats(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId
    ) throws SQLException {
        return entityService.getEntityStats(entityType, entityId);
    }

    @Operation(
        operationId = "getEntitySummary",
        summary = "Entity cassette dimension summary",
        description = "Returns a deduplicated dimension-cardinality breakdown (by source topic and message type) "
                     + "for this entity's events, optionally scoped to a time window. Each dimension is "
                     + "capped at the top 20 values by count, with the remainder folded into an \"__other__\" entry."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Dataset summary",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = CassetteSummary.class),
                examples = @ExampleObject(name = "summary", value = """
                    {
                      "totalRecords": 17,
                      "from": null,
                      "to": null,
                      "dimensions": {
                        "sourceTopic": [{"value": "customer-events", "count": 12}, {"value": "customer-orders", "count": 5}],
                        "messageType": [{"value": "Created", "count": 10}, {"value": "Updated", "count": 7}]
                      }
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/{entityId}/summary",
                produces = MediaType.APPLICATION_JSON_VALUE)
    public CassetteSummary getEntitySummary(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier — the summary covers only this entity's events", required = true, example = "cust-042")
            @PathVariable String entityId,
            @Parameter(description = "Include only records with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only records with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to
    ) throws SQLException {
        return entityService.getEntitySummary(entityType, entityId, from, to);
    }

    @Operation(
        operationId = "getEntityFileLocation",
        summary = "Entity physical file location",
        description = "Returns the exact number of physical Parquet files containing this entity's " +
                      "data, the object-store directory those files live in, and (if configured) a " +
                      "deep link into a storage console's file browser for that directory. Split from " +
                      "/stats into its own endpoint since this can be slower to compute than the rest " +
                      "of an entity's stats."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Entity file location",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = EntityFileLocation.class),
                examples = @ExampleObject(name = "location", value = """
                    {
                      "fileCount": 3,
                      "objectStoreDirectory": "s3://joxette-data/main/entity_customer/",
                      "storageConsoleUrl": "http://localhost:9001/rustfs/console/browser/?bucket=joxette-data&key=main%2Fentity_customer%2F"
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/{entityId}/storage",
                produces = MediaType.APPLICATION_JSON_VALUE)
    public EntityFileLocation getEntityFileLocation(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId
    ) throws SQLException {
        return entityService.getEntityFileLocation(entityType, entityId);
    }

    // =========================================================================
    // Batch / cohort replay
    // =========================================================================

    /** Maximum number of entity IDs accepted per batch request. */
    private static final int BATCH_MAX_IDS = 100;

    @Operation(
        operationId = "batchReplayEntities",
        summary     = "Batch-replay multiple entity histories (NDJSON)",
        description = "Streams the event histories for a cohort of entity IDs as newline-delimited JSON. " +
                      "Each line is a JSON object with an `entityId` field and an `event` field " +
                      "containing the `EntityRecord`. " +
                      "When `output=state` each line contains `entityId` and `state` instead. " +
                      "When `output=diff` each line contains `entityId` and `event` (a `DiffRecord`). " +
                      "When `response_format=portrait` or `response_format=timeline` each line " +
                      "contains `entityId` and the aggregate result for that entity. " +
                      "Events are grouped by entity (all events for entity 1, then entity 2, …) " +
                      "in the order the IDs appear in the request. " +
                      "Accepts at most " + BATCH_MAX_IDS + " entity IDs per request."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200",
            description = "NDJSON stream: one JSON object per event (or aggregate) per entity",
            content = @Content(mediaType = "application/x-ndjson",
                schema = @Schema(type = "string",
                    description = "One JSON object per line. Event lines: " +
                                  "`{\"entityId\":\"…\",\"event\":{…EntityRecord…}}`. " +
                                  "State lines: `{\"entityId\":\"…\",\"state\":{…}}`."))),
        @ApiResponse(responseCode = "400",
            description = "Invalid entity type, empty id list, or too many ids",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/batch",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = "application/x-ndjson")
    public ResponseEntity<StreamingResponseBody> batchReplayEntities(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true,
                       example = "order")
            @PathVariable String entityType,
            @Valid @RequestBody BatchReplayRequest req
    ) {
        validateLastNExclusivity(req.lastN(), req.from(), req.to());
        if (req.ids() == null || req.ids().isEmpty()) {
            throw new ValidationException("ids must be a non-empty list");
        }
        if (req.ids().size() > BATCH_MAX_IDS) {
            throw new ValidationException(
                    "ids list exceeds the maximum of " + BATCH_MAX_IDS + " entries");
        }

        ReplayOutputMode output         = req.output()         != null ? req.output()         : ReplayOutputMode.EVENTS;
        ResponseFormat   responseFormat = req.responseFormat() != null ? req.responseFormat() : ResponseFormat.EVENTS;

        StreamingResponseBody stream = sseHandler.<Map<String, Object>>streamNdjson(null, sink -> {
            for (String entityId : req.ids()) {
                if (output == ReplayOutputMode.STATE) {
                    List<EntityRecord> records = loadAllRecords(
                            entityType, entityId, req.from(), req.to(),
                            req.messageTypes(), req.lastN(), req.dedup());
                    StateFoldService.StateResult result = stateFoldService.fold(records, req.stateFold());
                    sink.accept(Map.of("entityId", entityId, "state", result));

                } else if (output == ReplayOutputMode.DIFF) {
                    List<EntityRecord> records = loadAllRecords(
                            entityType, entityId, req.from(), req.to(),
                            req.messageTypes(), req.lastN(), req.dedup());
                    for (DiffRecord dr : diffService.diff(records)) {
                        sink.accept(Map.of("entityId", entityId, "event", dr));
                    }

                } else if (responseFormat == ResponseFormat.TIMELINE) {
                    List<EntityRecord> records = loadAllRecords(
                            entityType, entityId, req.from(), req.to(),
                            req.messageTypes(), req.lastN(), req.dedup());
                    TimelineService.TimelineResult tl = timelineService.timeline(
                            entityType, entityId, records, req.timelineBucket());
                    sink.accept(Map.of("entityId", entityId, "timeline", tl));

                } else if (responseFormat == ResponseFormat.PORTRAIT) {
                    List<EntityRecord> records = loadAllRecords(
                            entityType, entityId, req.from(), req.to(),
                            req.messageTypes(), req.lastN(), req.dedup());
                    PortraitService.PortraitResult portrait = portraitService.portrait(
                            entityType, entityId, records, null);
                    sink.accept(Map.of("entityId", entityId, "portrait", portrait));

                } else {
                    // Default: stream all events for this entity
                    entityService.streamEntityEvents(
                            entityType, entityId, req.from(), req.to(),
                            record -> sink.accept(Map.of("entityId", entityId, "event", record)),
                            TransformPipeline.IDENTITY, "", Order.ASC,
                            null, null, req.messageTypes());
                }
            }
        });

        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .body(stream);
    }

    /**
     * Request body for {@code POST /cassettes/entities/{type}/batch}.
     */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    @io.swagger.v3.oas.annotations.media.Schema(
        description = "Request body for batch entity replay. Supports the same " +
                      "filters and output modes as the single-entity replay endpoint.")
    public record BatchReplayRequest(

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Entity IDs to replay (max " + BATCH_MAX_IDS + ")",
                example = "[\"order-1\", \"order-2\", \"order-3\"]")
            @jakarta.validation.constraints.NotEmpty
            List<String> ids,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Include only events with timestamp >= this value (ISO-8601 instant)")
            Instant from,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Include only events with timestamp <= this value (ISO-8601 instant)")
            Instant to,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Restrict to events with one of the given message type labels",
                name = "message_types",
                example = "[\"OrderCreated\", \"OrderPaid\"]")
            List<String> messageTypes,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Return only the last N events per entity",
                name = "last_n",
                example = "50")
            Integer lastN,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Deduplication policy: offset (default), value, or none",
                defaultValue = "offset")
            DedupPolicy dedup,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Output mode: events | state | diff",
                defaultValue = "events")
            ReplayOutputMode output,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "State fold strategy, only relevant when output=state",
                name = "state_fold")
            StateFoldStrategy stateFold,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Response shape per entity: events | timeline | portrait",
                name = "response_format",
                defaultValue = "events")
            ResponseFormat responseFormat,

            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Bucket granularity for response_format=timeline",
                name = "timeline_bucket")
            TimelineBucket timelineBucket
    ) {}

    // =========================================================================
    // Field suggestions
    // =========================================================================

    @Operation(
        operationId = "getTopicFields",
        summary = "JSONPath field suggestions for a topic cassette",
        description = "Samples the last `limit` messages from the topic cassette and returns " +
                      "deduplicated JSONPath paths extracted from the message value, plus fixed " +
                      "envelope paths ($.key, $.topic, …). Useful for autocomplete in query builders."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sorted list of JSONPath suggestions",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                examples = @ExampleObject(name = "fields", value =
                    "{\"fields\":[\"$.headers\",\"$.key\",\"$.offset\",\"$.partition\",\"$.timestamp\"," +
                    "\"$.topic\",\"$.value.orderId\",\"$.value.status\"]}")))
    })
    @GetMapping(value = "/topics/{topic}/fields", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, List<String>> getTopicFields(
            @Parameter(description = "Topic name", required = true)
            @PathVariable String topic,
            @Parameter(description = "Max messages to sample, 1 to 5000 (400 otherwise)")
            @RequestParam(defaultValue = "500") int limit) {
        return Map.of("fields", fieldSuggestionsService.forTopic(topic, limit));
    }

    @Operation(
        operationId = "getTopicMessageTypes",
        summary = "Distinct message_type values for a topic cassette",
        description = "Returns the set of distinct message_type labels recorded for this topic. " +
                      "Used to populate SOL MATCH autocompletion with real event type names."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sorted list of message type strings",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                examples = @ExampleObject(name = "types", value =
                    "{\"messageTypes\":[\"OrderCreated\",\"OrderUpdated\",\"PaymentReceived\"]}")))
    })
    @GetMapping(value = "/topics/{topic}/message-types", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, List<String>> getTopicMessageTypes(
            @Parameter(description = "Topic name", required = true)
            @PathVariable String topic,
            @Parameter(description = "Max distinct types to return")
            @RequestParam(defaultValue = "500") int limit) {
        return Map.of("messageTypes", fieldSuggestionsService.messageTypesForTopic(topic, limit));
    }

    @Operation(
        operationId = "getEntityFields",
        summary = "JSONPath field suggestions for an entity cassette",
        description = "Samples the last `limit` messages from the entity cassette and returns " +
                      "deduplicated JSONPath paths extracted from the message value, plus fixed " +
                      "envelope paths. Useful for autocomplete in query builders."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sorted list of JSONPath suggestions",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                examples = @ExampleObject(name = "fields", value =
                    "{\"fields\":[\"$.headers\",\"$.key\",\"$.offset\",\"$.partition\",\"$.timestamp\"," +
                    "\"$.topic\",\"$.value.entityId\",\"$.value.type\"]}")))
    })
    @GetMapping(value = "/entities/{entityType}/fields", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, List<String>> getEntityFields(
            @Parameter(description = "Entity type name", required = true)
            @PathVariable String entityType,
            @Parameter(description = "Max messages to sample, 1 to 5000 (400 otherwise)")
            @RequestParam(defaultValue = "500") int limit) {
        return Map.of("fields", fieldSuggestionsService.forEntityType(entityType, limit));
    }

    @Operation(
        operationId = "getEntitySolFields",
        summary = "Metadata-index fields of an entity type as SOL names",
        description = "Lists the indexed fields (`ix_<name>`) the entity type's source topics define today, " +
                      "with type, source, expression and the topics defining each. Used for SOL autocomplete. " +
                      "404 for an unknown entity type."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Index fields, sorted by name",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                examples = @ExampleObject(name = "indexFields", value =
                    "{\"indexFields\":[{\"name\":\"ix_amount\",\"type\":\"double\",\"source\":\"value\"," +
                    "\"expression\":\"$.amount\",\"topics\":[\"orders.events\"]}]}"))),
        @ApiResponse(responseCode = "404", description = "Unknown entity type")
    })
    @GetMapping(value = "/entities/{entityType}/sol-fields", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, List<com.joxette.streams.SolIndexFields.SolIndexField>> getEntitySolFields(
            @Parameter(description = "Entity type name", required = true)
            @PathVariable String entityType) throws SQLException {
        configRepository.findEntityType(entityType)
                .orElseThrow(() -> ResourceNotFoundException.entityType(entityType));
        return Map.of("indexFields", solIndexFields.describe(entityType));
    }

    @Operation(
        operationId = "getEntitySolHints",
        summary = "Field hints per SOL event, from the newest messages",
        description = "What the newest messages of each event look like, for completion in the SOL editor: field names as " +
                      "SOL reads them after `A[0].`, a likely kind, how often present, common values or an example, and the " +
                      "range of numbers and dates. A sample, not a schema: a field that isn't listed may still exist. " +
                      "Reads the newest 200 messages of each of the 50 events with the newest messages (`eventsCut` when " +
                      "there are more); a message recorded twice counts once, one over 256 KiB is skipped. At most 100 " +
                      "fields per event, 6 levels deep, only the first element of a list; texts over 128 characters are " +
                      "never returned. At most `joxette.sol.hints-max-files` data files are read (default 1000, the most " +
                      "recently recorded ones whose time range touches the window; embedded catalog only); when there are " +
                      "more, `recordedFrom` says from when on messages were looked at, and older ones are left out, " +
                      "unless fewer than 200 are found that way: then every file of the window is read. " +
                      "Metadata-index fields (`ix_<name>`) come with their declared kind, and with values " +
                      "when they read the message value. `from` and `to` are inclusive. A type with nothing recorded has " +
                      "no events. With `requestId`, `POST /timeline/requests/{id}/cancel` stops the request."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Hints, the event with the newest message first",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = com.joxette.streams.hints.SolHints.class),
                examples = @ExampleObject(name = "hints", value =
                    "{\"sampledPerEvent\":200,\"events\":[{\"name\":\"checkout\",\"sampled\":200,\"fields\":[" +
                    "{\"name\":\"plan\",\"kind\":\"text\",\"indexed\":false,\"present\":1.0,\"distinct\":2," +
                    "\"values\":[{\"value\":\"pro\",\"count\":140},{\"value\":\"free\",\"count\":60}]}," +
                    "{\"name\":\"amount\",\"kind\":\"number\",\"indexed\":false,\"present\":0.92,\"distinct\":180," +
                    "\"values\":[],\"example\":\"12.5\",\"min\":0.5,\"max\":940}]}],\"eventsCut\":false}"))),
        @ApiResponse(responseCode = "400", description = "Malformed `from`, `to` or `requestId`"),
        @ApiResponse(responseCode = "404", description = "Unknown entity type"),
        @ApiResponse(responseCode = "503", description = "Cancelled through its requestId (ERR_REQUEST_CANCELLED) or timed out (10 s)")
    })
    @GetMapping(value = "/entities/{entityType}/sol-hints", produces = MediaType.APPLICATION_JSON_VALUE)
    public com.joxette.streams.hints.SolHints getEntitySolHints(
            @Parameter(description = "Entity type name", required = true)
            @PathVariable String entityType,
            @Parameter(description = "Only messages at or after this time (ISO-8601)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Only messages at or before this time (ISO-8601)")
            @RequestParam(required = false) Instant to,
            @Parameter(description = com.joxette.timeline.StreamTimelineController.REQUEST_ID_DESCRIPTION)
            @RequestParam(required = false) String requestId) throws SQLException {
        UUID id = com.joxette.timeline.StreamTimelineController.parseRequestId(requestId);
        return timelineRequests.run(id, () -> solHintsService.hints(entityType, from, to));
    }

    @Operation(
        operationId = "getEntityMessageTypes",
        summary = "Distinct message_type values for an entity cassette",
        description = "Returns the set of distinct message_type labels recorded for this entity type. " +
                      "Used to populate SOL MATCH autocompletion with real event type names."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sorted list of message type strings",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                examples = @ExampleObject(name = "types", value =
                    "{\"messageTypes\":[\"OrderCreated\",\"OrderShipped\",\"OrderCancelled\"]}")))
    })
    @GetMapping(value = "/entities/{entityType}/message-types", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, List<String>> getEntityMessageTypes(
            @Parameter(description = "Entity type name", required = true)
            @PathVariable String entityType,
            @Parameter(description = "Max distinct types to return")
            @RequestParam(defaultValue = "500") int limit) {
        return Map.of("messageTypes", fieldSuggestionsService.messageTypesForEntityType(entityType, limit));
    }

    // =========================================================================
    // Scheduled replay management
    // =========================================================================

    @Operation(
        operationId = "listScheduledReplays",
        summary = "List pending scheduled replays",
        description = "Returns all replay requests that are currently pending (waiting for their start time) " +
                      "or actively streaming. Scheduled replays are held in memory only; they are lost on service restart. " +
                      "Results are ordered by scheduled start time ascending."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "List of pending and streaming scheduled replays",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "array", implementation = ScheduledReplay.class),
                examples = @ExampleObject(name = "list", value = """
                    [
                      {
                        "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
                        "kind": "topic",
                        "topic": "orders",
                        "scheduledAt": "2026-04-12T10:00:00Z",
                        "createdAt": "2026-04-12T09:55:00Z",
                        "status": "pending"
                      }
                    ]""")))
    })
    @GetMapping(value = "/scheduled", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<ScheduledReplay> listScheduledReplays() {
        return scheduledReplayService.list();
    }

    @Operation(
        operationId = "cancelScheduledReplay",
        summary = "Cancel a pending scheduled replay",
        description = "Cancels a scheduled replay before its start time. " +
                      "If the replay is in SSE or NDJSON mode the server sends a `cancelled` event/line " +
                      "and closes the stream. Cannot cancel a replay that is already streaming."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "204", description = "Replay cancelled successfully"),
        @ApiResponse(responseCode = "404", description = "Scheduled replay not found",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "400", description = "Replay cannot be cancelled in its current state",
            content = @Content(schema = @Schema(type = "string")))
    })
    @DeleteMapping("/scheduled/{id}")
    public ResponseEntity<Void> cancelScheduledReplay(
            @Parameter(description = "Scheduled replay ID returned when the replay was registered",
                       required = true, example = "a1b2c3d4-e5f6-7890-abcd-ef1234567890")
            @PathVariable String id
    ) {
        scheduledReplayService.cancel(id);
        return ResponseEntity.noContent().build();
    }

    // =========================================================================
    // Cassette lifecycle – stats, compaction, truncation
    // =========================================================================

    @Operation(
        operationId = "getTopicStats",
        summary = "Topic cassette statistics",
        description = "Returns the row count and size in bytes of the given topic's general cassette table."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Topic cassette statistics",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = CassetteStats.class),
                examples = @ExampleObject(name = "stats", value = """
                    {
                      "topic": "orders",
                      "tableName": "lake.main.general_orders",
                      "rowCount": 1048576,
                      "estimatedSizeBytes": 472514560,
                      "flushedSizeBytes": 471859200,
                      "inlinedRows": 1450
                    }"""))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/topics/{topic}/stats", produces = MediaType.APPLICATION_JSON_VALUE)
    public CassetteStats getTopicStats(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic
    ) throws SQLException {
        return lifecycle.getTopicCassetteStats(topic);
    }

    @Operation(
        operationId = "getTopicSummary",
        summary = "Topic cassette dimension summary",
        description = "Returns a deduplicated dimension-cardinality breakdown (by partition and message type) "
                     + "for the topic's general cassette, optionally scoped to a time window. Each dimension is "
                     + "capped at the top 20 values by count, with the remainder folded into an \"__other__\" entry."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Dataset summary",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = CassetteSummary.class),
                examples = @ExampleObject(name = "summary", value = """
                    {
                      "totalRecords": 128456,
                      "from": null,
                      "to": null,
                      "dimensions": {
                        "partition": [{"value": "3", "count": 40213}, {"value": "1", "count": 38010}],
                        "messageType": [{"value": "OrderCreated", "count": 88012}, {"value": null, "count": 1200}]
                      }
                    }"""))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/topics/{topic}/summary", produces = MediaType.APPLICATION_JSON_VALUE)
    public CassetteSummary getTopicSummary(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @Parameter(description = "Include only records with timestamp >= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Include only records with timestamp <= this value (ISO-8601 instant)")
            @RequestParam(required = false) Instant to
    ) throws SQLException {
        return topicService.getTopicSummary(topic, from, to);
    }

    @Operation(
        operationId = "getEntityStorageStats",
        summary = "Entity cassette storage statistics",
        description = "Returns per-bucket row counts and proportional size estimates for the given entity type's " +
                      "cassette table (`lake.main.entity_{entityType}`). " +
                      "Useful for detecting bucket skew and estimating storage usage."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Per-bucket storage statistics",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = EntityStorageStats.class),
                examples = @ExampleObject(name = "stats", value = """
                    {
                      "entityType": "order",
                      "tableName": "lake.main.entity_order",
                      "totalRows": 500000,
                      "totalEstimatedSizeBytes": 134217728,
                      "totalFlushedSizeBytes": 121634816,
                      "inlinedRows": 1450,
                      "buckets": [
                        {"bucket": 0, "rowCount": 2012, "estimatedSizeBytes": 539648},
                        {"bucket": 1, "rowCount": 1987, "estimatedSizeBytes": 532941}
                      ]
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/entities/{entityType}/storage", produces = MediaType.APPLICATION_JSON_VALUE)
    public EntityStorageStats getEntityStorageStats(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "order")
            @PathVariable String entityType
    ) throws SQLException {
        return lifecycle.getEntityTypeStorageStats(entityType);
    }

    /** Triggers a DuckDB CHECKPOINT to flush the WAL for the given topic's cassette. */
    @Operation(
        operationId = "compactTopicCassette",
        summary = "Compact topic cassette (CHECKPOINT)",
        description = "Triggers a DuckDB CHECKPOINT to flush the write-ahead log for the given topic's cassette, " +
                      "reducing WAL size and improving read performance. Returns 202 Accepted immediately."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "202", description = "Compaction triggered"),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping("/topics/{topic}/compact")
    public ResponseEntity<Void> compactTopic(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic
    ) throws SQLException {
        lifecycle.compactTopicCassette(topic);
        return ResponseEntity.accepted().build();
    }

    /** Deletes all rows for {@code topic} from {@code lake.cassette}. */
    @Operation(
        operationId = "truncateTopicCassette",
        summary = "Truncate topic cassette",
        description = "Permanently deletes all recorded messages for the given Kafka topic from `lake.cassette`. " +
                      "Returns the number of deleted rows. This operation cannot be undone."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Number of deleted rows",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "object"),
                examples = @ExampleObject(name = "result", value = "{\"deleted\": 42000}"))),
        @ApiResponse(responseCode = "409", description = "Compaction is currently in progress on this topic's cassette (ERR_CONFLICT) — nothing was deleted; retry shortly.",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/truncate", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Long>> truncateTopic(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic
    ) throws SQLException {
        long deleted = lifecycle.truncateTopicCassette(topic);
        return ResponseEntity.ok(Map.of("deleted", deleted));
    }

    /** Deletes all rows from {@code lake.main.entity_{entityType}}. */
    @Operation(
        operationId = "truncateEntityCassette",
        summary = "Truncate entity cassette",
        description = "Permanently deletes all recorded events for the given entity type from `lake.main.entity_{entityType}`. " +
                      "Returns the number of deleted rows. This operation cannot be undone. In the same transaction, " +
                      "the metadata index of the deleted events' general rows stops naming the type."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Number of deleted rows",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "object"),
                examples = @ExampleObject(name = "result", value = "{\"deleted\": 17000}"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "409", description = "Compaction is currently in progress on this entity type's cassette or on a general table whose index must be cleared, or the delete kept conflicting with concurrent writes (ERR_CONFLICT) — nothing was deleted; retry shortly.",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "503", description = "`reason: \"truncation-not-recorded\"` (ERR_UPSTREAM_UNAVAILABLE): " +
                "the rows WERE deleted, but the truncation watermark could not be written to the deletion ledger. " +
                "Retrying is safe and expected: the repeat deletes nothing more and writes the watermark.",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/truncate", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Long>> truncateEntity(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "order")
            @PathVariable String entityType
    ) throws SQLException {
        long deleted = lifecycle.truncateEntityCassette(entityType);
        return ResponseEntity.ok(Map.of("deleted", deleted));
    }

    // =========================================================================
    // GDPR entity deletion
    // =========================================================================

    /**
     * Permanently deletes all data for the given entity (right to erasure).
     * Removes rows from {@code lake.entity_{entityType}} and
     * {@code known_entities}, and clears the metadata index on the general rows
     * of the erased messages (see {@link CassetteLifecycleService#deleteEntityFromCassette}).
     */
    @Operation(
        operationId = "deleteEntity",
        summary = "Delete entity data (right to erasure)",
        description = "Permanently deletes all data for the given entity from `lake.entity_{entityType}` and " +
                      "`known_entities`. Intended to satisfy GDPR right-to-erasure requests. When the metadata " +
                      "index has written to a topic of the entity's rows, the general rows of those messages get " +
                      "their index metadata cleared in the same transaction as the delete (the general rows " +
                      "themselves are kept), so the erased id can't be found through the index either; that step " +
                      "runs on the write channel's drain and pauses recording while it runs. " +
                      "Idempotent: repeat it after a 409 or 503. " +
                      "Returns the total number of deleted rows across both tables (cleared general rows are not counted)."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Number of deleted rows",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "object"),
                examples = @ExampleObject(name = "result", value = "{\"deleted\": 17}"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type name",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "409", description = "Nothing was deleted; retry shortly (ERR_CONFLICT). With " +
                "`reason: \"table-locked\"` and `Retry-After: 5`: a compaction lock the erasure needs is held — by a " +
                "merge of the entity type's cassette or of a general table whose index must be cleared, or by a " +
                "previous attempt's work that is still running. Without a reason: a general table appeared while the " +
                "delete was starting, or the delete kept conflicting with concurrent writes (commit conflicts after 5 " +
                "attempts).",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "503", description = "ERR_UPSTREAM_UNAVAILABLE. With `reason: \"erasure-not-recorded\"`: " +
                "the erasure could not be recorded in the deletion ledger, so nothing was deleted; repeat the request. " +
                "The request waits for its work on the write channel at most `joxette.erasure.request-wait` " +
                "(default 45 s) in all. With `reason: \"maintenance-busy\"` and `Retry-After: 5`: the maintenance " +
                "queue is full or the work didn't start in time — nothing was changed. With `reason: " +
                "\"erasure-running\"` and `Retry-After: 5`: the work is still running — it will complete (compaction " +
                "locks are released when it ends) and repeating the request confirms it and deletes the " +
                "`known_entities` row. The UI repeats the request on both for up to 3 minutes. Without a reason: the " +
                "write channel is stopped.",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @DeleteMapping(value = "/entities/{entityType}/{entityId}",
                   produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Long>> deleteEntity(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier to erase", required = true, example = "cust-042")
            @PathVariable String entityId
    ) throws SQLException {
        long deleted = lifecycle.deleteEntityFromCassette(entityType, entityId);
        return ResponseEntity.ok(Map.of("deleted", deleted));
    }

    // =========================================================================
    // Snapshot management
    // =========================================================================

    @Operation(
        operationId = "listSnapshots",
        summary = "List database snapshots",
        description = "Returns all available DuckDB EXPORT DATABASE snapshots, ordered by creation time."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "List of snapshots",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "array", implementation = SnapshotInfo.class),
                examples = @ExampleObject(name = "list", value = """
                    [
                      {
                        "name": "snapshot-before-migration",
                        "createdAt": "2024-06-01T00:00:00Z",
                        "sizeBytes": 1073741824
                      }
                    ]"""))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @GetMapping(value = "/snapshots", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<SnapshotInfo> listSnapshots() throws SQLException {
        return lifecycle.listSnapshots();
    }

    @Operation(
        operationId = "createSnapshot",
        summary = "Create database snapshot",
        description = "Exports the full DuckLake database as a named snapshot using `EXPORT DATABASE`. " +
                      "If `name` is omitted from the request body a timestamp-based name is generated. " +
                      "Returns the created snapshot metadata with HTTP 201."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "201", description = "Snapshot created",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = SnapshotInfo.class),
                examples = @ExampleObject(name = "created", value = """
                    {
                      "name": "snapshot-before-migration",
                      "createdAt": "2024-06-01T00:00:00Z",
                      "sizeBytes": 1073741824
                    }"""))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/snapshots",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SnapshotInfo> createSnapshot(
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Optional snapshot name. If omitted a timestamp-based name is used.",
                content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                    schema = @Schema(type = "object"),
                    examples = @ExampleObject(value = "{\"name\": \"snapshot-before-migration\"}")))
            @RequestBody Map<String, String> body
    ) throws SQLException {
        String name = body.getOrDefault("name",
                "snapshot-" + Instant.now().toEpochMilli());
        SnapshotInfo info = lifecycle.createSnapshot(name);
        return ResponseEntity.status(201).body(info);
    }

    @Operation(
        operationId = "exportSnapshotToObjectStore",
        summary = "Export snapshot to object store",
        description = "Creates a named DuckDB `EXPORT DATABASE` snapshot, uploads all exported files to the " +
                      "configured S3-compatible object store, then removes the local snapshot directory. " +
                      "Requires `joxette.object-store.bucket` to be set. " +
                      "Returns the snapshot metadata including the S3 base URI."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "201", description = "Snapshot exported to object store",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ObjectStoreSnapshotInfo.class),
                examples = @ExampleObject(name = "exported", value = """
                    {
                      "name": "snap-before-deploy",
                      "createdAt": "2024-06-01T00:00:00Z",
                      "sizeBytes": 1073741824,
                      "objectStoreUri": "s3://my-bucket/snapshots/snap-before-deploy/"
                    }"""))),
        @ApiResponse(responseCode = "500", description = "Object store not configured or upload failed",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/snapshots/export-to-object-store",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ObjectStoreSnapshotInfo> exportSnapshotToObjectStore(
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Optional snapshot name. If omitted a timestamp-based name is used.",
                content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                    schema = @Schema(type = "object"),
                    examples = @ExampleObject(value = "{\"name\": \"snap-before-deploy\"}")))
            @RequestBody Map<String, String> body
    ) throws SQLException {
        String name = body.getOrDefault("name", "snapshot-" + Instant.now().toEpochMilli());
        ObjectStoreSnapshotInfo info = lifecycle.exportSnapshotToObjectStore(name);
        return ResponseEntity.status(201).body(info);
    }

    @Operation(
        operationId = "restoreSnapshot",
        summary = "Restore database snapshot",
        description = "Restores the DuckLake database from a previously created named snapshot using `IMPORT DATABASE`. " +
                      "All current data is replaced by the snapshot contents."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Snapshot restored successfully"),
        @ApiResponse(responseCode = "404", description = "Snapshot not found"),
        @ApiResponse(responseCode = "409", description = "Either compaction is currently in progress on one of the " +
            "cassette tables (ERR_CONFLICT) — refused up front, before any recorder is paused or data replaced; " +
            "retry shortly — or restored row counts did not match the snapshot's stored metadata " +
            "(ERR_SNAPSHOT_VERIFICATION_FAILED) — the backing Parquet file(s) may be corrupted or truncated. " +
            "By the time this is detected, IMPORT DATABASE has already replaced the current catalog contents " +
            "with the (unverified) snapshot data; there is no automatic rollback to the pre-restore state.",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(type = "object"))),
        @ApiResponse(responseCode = "503", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/snapshots/{name}/restore")
    public ResponseEntity<Void> restoreSnapshot(
            @Parameter(description = "Snapshot name to restore", required = true, example = "snapshot-before-migration")
            @PathVariable String name
    ) throws SQLException {
        lifecycle.restoreSnapshot(name);
        return ResponseEntity.ok().build();
    }

    @Operation(
        operationId = "rebuildKnownEntities",
        summary = "Rebuild known_entities registry from cassette data",
        description = "Scans all entity cassette tables (`lake.main.entity_*`) and rebuilds the " +
                      "`known_entities` registry from scratch, treating each table's live row " +
                      "count (including zero) as authoritative. " +
                      "Set `recoverOrphanedFiles=true` to additionally opt into a disaster-recovery " +
                      "fallback for tables the catalog has zero live rows AND zero tracked file " +
                      "history for — the state consistent with the local `.ducklake` catalog file " +
                      "having been lost/reset while the original Parquet files remain orphaned on " +
                      "object storage. The fallback is scoped strictly to that table's own on-disk " +
                      "path and reliably skips a table whose zero rows are the result of a GDPR " +
                      "erase or truncate (the current catalog snapshot still lists that table's " +
                      "underlying file for those two operations). It is NOT guaranteed to skip a " +
                      "table emptied by the retention job: retention immediately rewrites its " +
                      "delete-heavy files, which can drop a fully-deleted file from the current " +
                      "snapshot's file listing, making a retention-emptied table look identical to " +
                      "a genuinely lost/never-populated one to this check — a known, unresolved " +
                      "residual risk under `recoverOrphanedFiles=true`. Only pass true as a " +
                      "deliberate operator action after confirming catalog loss, not routinely. " +
                      "Returns the number of entity rows upserted."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Rebuild complete",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(type = "object"),
                examples = @ExampleObject(value = "{\"rebuilt\": 4217}"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/rebuild-known-entities",
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Long>> rebuildKnownEntities(
            @RequestParam(name = "recoverOrphanedFiles", defaultValue = "false") boolean recoverOrphanedFiles
    ) throws SQLException {
        long rebuilt = lifecycle.rebuildKnownEntities(recoverOrphanedFiles);
        return ResponseEntity.ok(Map.of("rebuilt", rebuilt));
    }

    // =========================================================================
    // Replay-to-topic
    // =========================================================================

    @Operation(
        operationId = "replayTopicToTopicJson",
        summary     = "Replay general cassette back to a Kafka topic (JSON)",
        description = "Reads every matching record from the general cassette for `sourceTopic` in " +
                      "`kafka_timestamp ASC` order and produces each one to `targetTopic`, " +
                      "preserving the original Kafka timestamp. " +
                      "Blocks until all records have been sent, then returns the final " +
                      "`ReplayProgress` summary. " +
                      "For a live progress stream use `Accept: text/event-stream`."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Replay complete – final progress summary",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ReplayProgress.class),
                examples = @ExampleObject(name = "done", value = """
                    {
                      "status": "completed",
                      "targetTopic": "orders-replay",
                      "sentCount": 42000,
                      "errorCount": 0,
                      "currentTimestamp": "2024-06-01T12:00:00Z"
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Missing or invalid targetTopic",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database or Kafka error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/replay-to-topic",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ReplayProgress replayTopicToTopicJson(
            @Parameter(description = "Source Kafka topic name (cassette to replay from)",
                       required = true, example = "orders")
            @PathVariable String topic,
            @Parameter(description = "Replay speed multiplier: 1.0 = real-time, 2.0 = double speed, 0.5 = half speed. " +
                                     "Inter-message delay = (next_ts − prev_ts) / speed",
                       example = "1.0")
            @RequestParam(name = "speed", defaultValue = "1.0") double speed,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Target topic and optional filters",
                content = @Content(schema = @Schema(implementation = ReplayToTopicRequest.class)))
            @Valid @RequestBody ReplayToTopicRequest req
    ) throws SQLException {
        if (speed <= 0) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        ensureAllMappedTargets(req, topic);
        ReplayProgress[] result = {null};
        try {
            engineFor(null).replayTopic(topic, req, speed, p -> result[0] = p);
        } catch (IllegalArgumentException ex) {
            throw com.joxette.api.error.ValidationException.field("partitionStrategy", ex.getMessage());
        }
        return result[0];
    }

    @Operation(
        operationId = "replayTopicToTopicSse",
        summary     = "Replay general cassette back to a Kafka topic (SSE)",
        description = "Streams `ReplayProgress` events as Server-Sent Events while replaying " +
                      "the general cassette for `sourceTopic` to `targetTopic`. " +
                      "A progress event is emitted every 100 records. " +
                      "The final event has `status: completed` (or `status: failed` on error). " +
                      "Use `Accept: application/json` for a blocking single-response variant."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "SSE stream of ReplayProgress events",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(type = "string"),
                examples = @ExampleObject(name = "event", value =
                    "data: {\"status\":\"in_progress\",\"targetTopic\":\"orders-replay\"," +
                          "\"sentCount\":100,\"errorCount\":0," +
                          "\"currentTimestamp\":\"2024-01-01T00:01:40Z\"}\n\n"))),
        @ApiResponse(responseCode = "400", description = "Missing or invalid targetTopic",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/replay-to-topic",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter replayTopicToTopicSse(
            @Parameter(description = "Source Kafka topic name (cassette to replay from)",
                       required = true, example = "orders")
            @PathVariable String topic,
            @Parameter(description = "Replay speed multiplier: 1.0 = real-time, 2.0 = double speed, 0.5 = half speed. " +
                                     "Inter-message delay = (next_ts − prev_ts) / speed",
                       example = "1.0")
            @RequestParam(name = "speed", defaultValue = "1.0") double speed,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Target topic and optional filters",
                content = @Content(schema = @Schema(implementation = ReplayToTopicRequest.class)))
            @Valid @RequestBody ReplayToTopicRequest req
    ) {
        if (speed <= 0) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        ensureAllMappedTargets(req, topic);
        String effectiveTopic = ReplayEngine.resolveTargetTopic(req, topic);
        FlowReplayEngine fre = flowEngineFor(null);
        return replayViaSse(topic, effectiveTopic,
                sink -> fre.replayTopic(topic, req, speed, sink));
    }

    @Operation(
        operationId = "replayEntityToTopicJson",
        summary     = "Replay entity cassette back to a Kafka topic (JSON)",
        description = "Reads every matching event for `entityId` from the entity cassette " +
                      "`lake.main.entity_{entityType}` and produces each one to `targetTopic`. " +
                      "Events span multiple source topics and are merge-sorted by " +
                      "`kafka_timestamp ASC` before producing. " +
                      "Blocks until all records have been sent, then returns the final " +
                      "`ReplayProgress` summary. " +
                      "For a live progress stream use `Accept: text/event-stream`."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Replay complete – final progress summary",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ReplayProgress.class),
                examples = @ExampleObject(name = "done", value = """
                    {
                      "status": "completed",
                      "targetTopic": "customer-replay",
                      "sentCount": 17,
                      "errorCount": 0,
                      "currentTimestamp": "2024-06-01T10:00:00Z"
                    }"""))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type or missing targetTopic",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database or Kafka error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/{entityId}/replay-to-topic",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ReplayProgress replayEntityToTopicJson(
            @Parameter(description = "Entity type (must match `[a-z][a-z0-9_]*`)",
                       required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @Parameter(description = "Replay speed multiplier: 1.0 = real-time, 2.0 = double speed, 0.5 = half speed. " +
                                     "Inter-message delay = (next_ts − prev_ts) / speed",
                       example = "1.0")
            @RequestParam(name = "speed", defaultValue = "1.0") double speed,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Target topic and optional timestamp filters",
                content = @Content(schema = @Schema(implementation = ReplayToTopicRequest.class)))
            @Valid @RequestBody ReplayToTopicRequest req
    ) throws SQLException {
        if (speed <= 0) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        ensureAllMappedTargetsForEntity(req, entityType);
        ReplayProgress[] result = {null};
        try {
            engineFor(null).replayEntity(entityType, entityId, req, speed, p -> result[0] = p);
        } catch (IllegalArgumentException ex) {
            throw com.joxette.api.error.ValidationException.field("partitionStrategy", ex.getMessage());
        }
        return result[0];
    }

    @Operation(
        operationId = "replayEntityToTopicSse",
        summary     = "Replay entity cassette back to a Kafka topic (SSE)",
        description = "Streams `ReplayProgress` events as Server-Sent Events while replaying " +
                      "the entity cassette for `entityId` to `targetTopic`. " +
                      "Events from all source topics are merge-sorted by `kafka_timestamp` before " +
                      "being produced. " +
                      "A progress event is emitted every 100 records. " +
                      "The final event has `status: completed` (or `status: failed` on error). " +
                      "Use `Accept: application/json` for a blocking single-response variant."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "SSE stream of ReplayProgress events",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(type = "string"),
                examples = @ExampleObject(name = "event", value =
                    "data: {\"status\":\"completed\",\"targetTopic\":\"customer-replay\"," +
                          "\"sentCount\":17,\"errorCount\":0," +
                          "\"currentTimestamp\":\"2024-06-01T10:00:00Z\"}\n\n"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type or missing targetTopic",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/{entityId}/replay-to-topic",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter replayEntityToTopicSse(
            @Parameter(description = "Entity type (must match `[a-z][a-z0-9_]*`)",
                       required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @Parameter(description = "Replay speed multiplier: 1.0 = real-time, 2.0 = double speed, 0.5 = half speed. " +
                                     "Inter-message delay = (next_ts − prev_ts) / speed",
                       example = "1.0")
            @RequestParam(name = "speed", defaultValue = "1.0") double speed,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Target topic and optional timestamp filters",
                content = @Content(schema = @Schema(implementation = ReplayToTopicRequest.class)))
            @Valid @RequestBody ReplayToTopicRequest req
    ) throws java.sql.SQLException {
        if (speed <= 0) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        ensureAllMappedTargetsForEntity(req, entityType);
        String effectiveTopic = ReplayEngine.resolveTargetTopic(req, entityType);
        FlowReplayEngine fre = flowEngineFor(null);
        return replayViaSse(entityType + "/" + entityId, effectiveTopic,
                sink -> fre.replayEntity(entityType, entityId, req, speed, sink));
    }

    // =========================================================================
    // POST replay endpoints (for large transform pipelines in request body)
    // =========================================================================

    @Operation(
        operationId = "replayTopicPostJson",
        summary     = "Replay topic records via POST (JSON)",
        description = "POST variant of `GET /cassettes/topics/{topic}` that accepts an inline transform " +
                      "pipeline or preset reference in the request body. " +
                      "Useful when the pipeline JSON is too large to URL-encode.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Paginated list of cassette records",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = PagedResponse.class))),
        @ApiResponse(responseCode = "202", description = "Replay scheduled",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ScheduledReplayResponse.class))),
        @ApiResponse(responseCode = "400", description = "Invalid transform steps or request body",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/replay",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> replayTopicPostJson(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Filter params, optional transform pipeline, and optional scheduling",
                content = @Content(schema = @Schema(implementation = TopicReplayBody.class)))
            @Valid @RequestBody TopicReplayBody body
    ) throws SQLException {
        Instant scheduledAt = resolveScheduledAt(body.startAt(), body.startDelayMs());
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerTopicReplay(
                    topic, scheduledAt,
                    body.from(), body.to(), body.partition(), body.offsetFrom(), body.offsetTo());
            return ResponseEntity.accepted().body(new ScheduledReplayResponse(id, scheduledAt));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformStepsFromBody(body.transform(), body.transformPreset());
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        return ResponseEntity.ok(
                topicService.query(topic,
                        body.from(), body.to(), body.partition(), body.offsetFrom(), body.offsetTo(),
                        body.limit(), body.cursor(), pipeline, replayId));
    }

    @Operation(
        operationId = "replayTopicPostSse",
        summary     = "Replay topic records via POST (SSE)",
        description = "POST variant of the SSE topic replay endpoint. " +
                      "Accepts the transform pipeline in the request body instead of as a query param.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Server-Sent Event stream of cassette records",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "400", description = "Invalid transform steps",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/replay",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter replayTopicPostSse(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Filter params and transform pipeline",
                content = @Content(schema = @Schema(implementation = TopicReplayBody.class)))
            @Valid @RequestBody TopicReplayBody body
    ) {
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformStepsFromBody(body.transform(), body.transformPreset());
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        String preambleName = userSteps.isEmpty() ? null : "transform";
        String preambleData = userSteps.isEmpty() ? null
                : buildTransformEventJson(userSteps, body.transformPreset());
        return sseHandler.<CassetteRecord>streamSse(preambleName, preambleData,
                sink -> topicService.streamAll(topic,
                        body.from(), body.to(), body.partition(), body.offsetFrom(), body.offsetTo(),
                        sink, pipeline, replayId));
    }

    @Operation(
        operationId = "replayTopicPostNdjson",
        summary     = "Replay topic records via POST (NDJSON)",
        description = "POST variant of the NDJSON topic replay endpoint. " +
                      "Accepts the transform pipeline in the request body instead of as a query param.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "NDJSON stream of cassette records",
            content = @Content(mediaType = "application/x-ndjson",
                schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "400", description = "Invalid transform steps",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/replay",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = "application/x-ndjson")
    public ResponseEntity<StreamingResponseBody> replayTopicPostNdjson(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Filter params and transform pipeline",
                content = @Content(schema = @Schema(implementation = TopicReplayBody.class)))
            @Valid @RequestBody TopicReplayBody body
    ) {
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformStepsFromBody(body.transform(), body.transformPreset());
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        String preamble = userSteps.isEmpty() ? null
                : buildTransformNdjsonLine(userSteps, body.transformPreset());
        StreamingResponseBody stream = sseHandler.<CassetteRecord>streamNdjson(preamble,
                sink -> topicService.streamAll(topic,
                        body.from(), body.to(), body.partition(), body.offsetFrom(), body.offsetTo(),
                        sink, pipeline, replayId));
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .body(stream);
    }

    @Operation(
        operationId = "replayEntityPostJson",
        summary     = "Replay entity events via POST (JSON)",
        description = "POST variant of `GET /cassettes/entities/{entityType}/{entityId}` that accepts an " +
                      "inline transform pipeline or preset reference in the request body.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Paginated list of entity event records",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = PagedResponse.class))),
        @ApiResponse(responseCode = "202", description = "Replay scheduled",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = ScheduledReplayResponse.class))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type, transform steps, or request body",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/{entityId}/replay",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> replayEntityPostJson(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Filter params, optional transform pipeline, and optional scheduling",
                content = @Content(schema = @Schema(implementation = EntityReplayBody.class)))
            @Valid @RequestBody EntityReplayBody body
    ) throws SQLException {
        validateLastNExclusivity(body.lastN(), body.from(), body.to(), body.cursor());
        Instant scheduledAt = resolveScheduledAt(body.startAt(), body.startDelayMs());
        if (scheduledAt != null) {
            String id = scheduledReplayService.registerEntityReplay(
                    entityType, entityId, scheduledAt, body.from(), body.to());
            return ResponseEntity.accepted().body(new ScheduledReplayResponse(id, scheduledAt));
        }
        if (body.sol() != null) {
            SolProcessed processed = applySol(entityType, entityId, body.sol(), body.solOutput(),
                    body.from(), body.to());
            if (body.solOutput() == SolOutput.SUMMARY) {
                return ResponseEntity.ok(processed.summary());
            }
            return ResponseEntity.ok(new PagedResponse<>(processed.records(), null, false, null, processed.summary()));
        }
        if (body.output() == ReplayOutputMode.STATE) {
            return ResponseEntity.ok(applyStateFold(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup(),
                    body.stateFold()));
        }
        if (body.output() == ReplayOutputMode.DIFF) {
            return ResponseEntity.ok(applyDiff(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup()));
        }
        if (body.responseFormat() == ResponseFormat.TIMELINE) {
            List<EntityRecord> records = loadAllRecords(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup());
            return ResponseEntity.ok(timelineService.timeline(entityType, entityId, records,
                    body.timelineBucket()));
        }
        if (body.responseFormat() == ResponseFormat.PORTRAIT) {
            List<EntityRecord> records = loadAllRecords(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup());
            StateFoldService.StateResult state = body.output() == ReplayOutputMode.STATE
                    ? stateFoldService.fold(records, body.stateFold()) : null;
            return ResponseEntity.ok(portraitService.portrait(entityType, entityId, records, state));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformStepsFromBody(body.transform(), body.transformPreset());
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        return ResponseEntity.ok(
                entityService.queryEntityEvents(entityType, entityId,
                        body.from(), body.to(), body.limit(), body.cursor(), pipeline, replayId,
                        Order.ASC, body.messageTypes(), body.lastN(), body.dedup()));
    }

    @Operation(
        operationId = "replayEntityPostSse",
        summary     = "Replay entity events via POST (SSE)",
        description = "POST variant of the SSE entity replay endpoint. " +
                      "Accepts the transform pipeline in the request body instead of as a query param.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Server-Sent Event stream of entity records",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE,
                schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type or transform steps",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/{entityId}/replay",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter replayEntityPostSse(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Filter params and transform pipeline",
                content = @Content(schema = @Schema(implementation = EntityReplayBody.class)))
            @Valid @RequestBody EntityReplayBody body
    ) throws SQLException {
        validateLastNExclusivity(body.lastN(), body.from(), body.to());
        if (body.sol() != null) {
            SolProcessed processed = applySol(entityType, entityId, body.sol(), body.solOutput(),
                    body.from(), body.to());
            String summaryJson = toJson(processed.summary());
            List<EntityRecord> solRecords = processed.records();
            return sseHandler.<EntityRecord>streamSse("sol_summary", summaryJson,
                    sink -> solRecords.forEach(sink));
        }
        if (body.output() == ReplayOutputMode.STATE) {
            StateFoldService.StateResult result = applyStateFold(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup(),
                    body.stateFold());
            return sseHandler.<EntityRecord>streamSse("state", toJson(result), sink -> {});
        }
        if (body.output() == ReplayOutputMode.DIFF) {
            List<DiffRecord> diffs = applyDiff(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup());
            return sseHandler.<DiffRecord>streamSse(null, null, sink -> diffs.forEach(sink));
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformStepsFromBody(body.transform(), body.transformPreset());
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        if (body.lastN() != null) {
            List<EntityRecord> tail = entityService.queryEntityEvents(
                    entityType, entityId, null, null, body.lastN(), null,
                    pipeline, replayId, Order.ASC, body.messageTypes(), body.lastN(), body.dedup()).data();
            return sseHandler.<EntityRecord>streamSse(null, null, sink -> tail.forEach(sink));
        }
        String preambleName = userSteps.isEmpty() ? null : "transform";
        String preambleData = userSteps.isEmpty() ? null
                : buildTransformEventJson(userSteps, body.transformPreset());
        return sseHandler.<EntityRecord>streamSse(preambleName, preambleData,
                sink -> entityService.streamEntityEvents(entityType, entityId,
                        body.from(), body.to(), sink, pipeline, replayId,
                        Order.ASC, null, null, body.messageTypes()));
    }

    @Operation(
        operationId = "replayEntityPostNdjson",
        summary     = "Replay entity events via POST (NDJSON)",
        description = "POST variant of the NDJSON entity replay endpoint. " +
                      "Accepts the transform pipeline in the request body instead of as a query param.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "NDJSON stream of entity records",
            content = @Content(mediaType = "application/x-ndjson",
                schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type or transform steps",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/{entityId}/replay",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = "application/x-ndjson")
    public ResponseEntity<StreamingResponseBody> replayEntityPostNdjson(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "customer")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "cust-042")
            @PathVariable String entityId,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(
                description = "Filter params and transform pipeline",
                content = @Content(schema = @Schema(implementation = EntityReplayBody.class)))
            @Valid @RequestBody EntityReplayBody body
    ) throws SQLException {
        validateLastNExclusivity(body.lastN(), body.from(), body.to());
        if (body.sol() != null) {
            SolProcessed processed = applySol(entityType, entityId, body.sol(), body.solOutput(),
                    body.from(), body.to());
            String preamble = "{\"_sol_summary\":" + toJson(processed.summary()) + "}";
            List<EntityRecord> solRecords = processed.records();
            StreamingResponseBody stream = sseHandler.<EntityRecord>streamNdjson(preamble,
                    sink -> solRecords.forEach(sink));
            return ResponseEntity.ok()
                    .contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(stream);
        }
        if (body.output() == ReplayOutputMode.STATE) {
            StateFoldService.StateResult result = applyStateFold(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup(),
                    body.stateFold());
            StreamingResponseBody stateStream = sseHandler.<EntityRecord>streamNdjson(toJson(result), sink -> {});
            return ResponseEntity.ok()
                    .contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(stateStream);
        }
        if (body.output() == ReplayOutputMode.DIFF) {
            List<DiffRecord> diffs = applyDiff(entityType, entityId,
                    body.from(), body.to(), body.messageTypes(), body.lastN(), body.dedup());
            StreamingResponseBody diffStream = sseHandler.<DiffRecord>streamNdjson(null,
                    sink -> diffs.forEach(sink));
            return ResponseEntity.ok()
                    .contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(diffStream);
        }
        String replayId = newReplayId();
        List<TransformStep> userSteps = resolveTransformStepsFromBody(body.transform(), body.transformPreset());
        TransformPipeline pipeline = new TransformPipeline(userSteps, metadataInjector);
        if (body.lastN() != null) {
            List<EntityRecord> tail = entityService.queryEntityEvents(
                    entityType, entityId, null, null, body.lastN(), null,
                    pipeline, replayId, Order.ASC, body.messageTypes(), body.lastN(), body.dedup()).data();
            StreamingResponseBody tailStream = sseHandler.<EntityRecord>streamNdjson(null, sink -> tail.forEach(sink));
            return ResponseEntity.ok()
                    .contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(tailStream);
        }
        String preamble = userSteps.isEmpty() ? null
                : buildTransformNdjsonLine(userSteps, body.transformPreset());
        StreamingResponseBody stream = sseHandler.<EntityRecord>streamNdjson(preamble,
                sink -> entityService.streamEntityEvents(entityType, entityId,
                        body.from(), body.to(), sink, pipeline, replayId,
                        Order.ASC, null, null, body.messageTypes()));
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .body(stream);
    }

    // =========================================================================
    // Sequence matching
    // =========================================================================

    @Operation(
        operationId = "matchTopicSequences",
        summary = "Match message sequences in a topic cassette",
        description = "Scans the general cassette for the given topic in timestamp order and runs an " +
                      "NFA-style sequence match over the step predicates supplied in the request body. " +
                      "Returns aggregate statistics (totalMessages, matchRate, per-step reachRates) " +
                      "and up to `limit` (default 25) example MatchedSequence objects."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sequence match results",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = SequenceMatchService.SequenceMatchResponse.class))),
        @ApiResponse(responseCode = "400", description = "Invalid request body",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/topics/{topic}/match-sequences",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SequenceMatchService.SequenceMatchResponse matchTopicSequences(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @Valid @RequestBody SequenceMatchService.SequenceMatchRequest req
    ) throws SQLException {
        return sequenceMatchService.matchTopic(topicService, topic, req);
    }

    @Operation(
        operationId = "matchEntitySequences",
        summary = "Match message sequences in an entity cassette",
        description = "Scans the entity cassette for the given entity type/id in timestamp order and runs " +
                      "an NFA-style sequence match over the step predicates supplied in the request body. " +
                      "Returns aggregate statistics and up to `limit` (default 25) example sequences."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sequence match results",
            content = @Content(mediaType = MediaType.APPLICATION_JSON_VALUE,
                schema = @Schema(implementation = SequenceMatchService.SequenceMatchResponse.class))),
        @ApiResponse(responseCode = "400", description = "Invalid entity type or request body",
            content = @Content(schema = @Schema(type = "string"))),
        @ApiResponse(responseCode = "500", description = "Database error",
            content = @Content(schema = @Schema(type = "string")))
    })
    @PostMapping(value = "/entities/{entityType}/match-sequences",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SequenceMatchService.SequenceMatchResponse matchEntitySequences(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "order")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "order-42")
            @RequestParam String entityId,
            @Valid @RequestBody SequenceMatchService.SequenceMatchRequest req
    ) throws SQLException {
        return sequenceMatchService.matchEntity(entityService, entityType, entityId, req);
    }

    // =========================================================================
    // SOL (Sequence Operations Language) matching
    // =========================================================================

    /** Request body for a SOL query. */
    public record SolMatchRequest(
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "SOL query string",
                example = "match Login(login) >> * >> Buy(purchase)\nif duration(Login, Buy) < 5min")
            String query,
            Instant from,
            Instant to,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "JSON field path (dot-separated) to use as the event name when " +
                              "message_type is NULL. Useful for topic cassettes that have no " +
                              "topic_message_type_matchers configured. E.g. \"type\" or \"eventType\".",
                example = "type")
            String typeField
    ) {}

    /** Response for a SOL match query. */
    public record SolMatchResponse(
            List<EntityRecord>              records,
            boolean                         matched,
            List<String>                    unexpectedNulls,
            Map<String, SolMatchService.TagSpan> tags,
            int                             sequenceLength,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Topic queries only: the time of the last message searched, when the window holds more " +
                              "messages than one query searches; null when all of them were searched")
            Instant                         searchedUntil
    ) {}

    /** A topic SOL query's sequence is held in memory and matched as one, so it searches at most this many messages. */
    static final int SOL_TOPIC_MAX_MESSAGES = 20_000;

    @Operation(
        operationId = "solMatchEntity",
        summary     = "Run a SOL query against an entity cassette",
        description = "Loads the full ordered event sequence for the given entity, executes the " +
                      "SOL (Sequence Operations Language) query, and returns the events that " +
                      "survive the pipeline (after MATCH / FILTER / SET / REPLACE / COMBINE). " +
                      "The `matched` flag is true when the last `match` found an occurrence, or, when the last " +
                      "match operation is `match split`, when one of its occurrences survives every later " +
                      "operation (FILTER, REPLACE, COMBINE; a REPLACE that rewrites an occurrence keeps it " +
                      "matched but drops its element spans). " +
                      "`unexpectedNulls` lists any expressions that were null-cast during evaluation."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "SOL match result"),
        @ApiResponse(responseCode = "400", description = "SOL parse error or invalid entity type"),
        @ApiResponse(responseCode = "404", description = "Entity type not found"),
        @ApiResponse(responseCode = "500", description = "Database error")
    })
    @PostMapping(value    = "/entities/{entityType}/{entityId}/sol-match",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SolMatchResponse solMatchEntity(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "order")
            @PathVariable String entityType,
            @Parameter(description = "Entity identifier", required = true, example = "order-42")
            @PathVariable String entityId,
            @Valid @RequestBody SolMatchRequest req
    ) throws SQLException {
        SolMatchService.SolMatchResult result =
                solMatchService.match(entityType, entityId, req.query(), req.from(), req.to());
        return new SolMatchResponse(result.records(), result.matched(), result.unexpectedNulls(),
                result.tags(), result.sequenceLength(), null);
    }

    @Operation(
        operationId = "solMatchTopic",
        summary     = "Run a SOL query against a topic cassette",
        description = "Loads the topic's first 20,000 messages in the window (as a single sequence " +
                      "ordered by timestamp; `searchedUntil` is set when the window holds more), executes the SOL query, and returns the surviving events. " +
                      "`matched` follows the same rule as for an entity: the last `match` found an occurrence, " +
                      "or an occurrence of a last `match split` survives every later operation. " +
                      "With `requestId`, `POST /timeline/requests/{id}/cancel` stops the request."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "SOL match result"),
        @ApiResponse(responseCode = "400", description = "SOL parse error or malformed `requestId`"),
        @ApiResponse(responseCode = "503", description = "Cancelled through its requestId (ERR_REQUEST_CANCELLED) or timed out (30 s)")
    })
    @PostMapping(value    = "/topics/{topic}/sol-match",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SolMatchResponse solMatchTopic(
            @Parameter(description = "Kafka topic name", required = true, example = "orders")
            @PathVariable String topic,
            @Valid @RequestBody SolMatchRequest req,
            @Parameter(description = "Id (UUID) to cancel this request by")
            @RequestParam(required = false) String requestId
    ) throws SQLException {
        UUID id = com.joxette.timeline.StreamTimelineController.parseRequestId(requestId);
        var program = com.sol.parser.SolParser.parse(req.query());   // before the load: a typo costs no scan
        TopicReplayService.FirstRecords first = timelineRequests.run(id, () ->
                topicService.loadFirst(solQueryExecutor, topic, req.from(), req.to(), SOL_TOPIC_MAX_MESSAGES));
        // General cassette: a flat sequence keyed by topic name
        List<EntityRecord> records = first.records().stream()
                .map(r -> cassetteToEntity(r, topic, req.typeField())).toList();
        com.sol.model.Sequence sequence = EntityRecordAdapter.toSequence(topic, records);
        com.sol.engine.SolResult result = com.sol.engine.SolEngine.execute(program, sequence);
        SolResultMapper.Mapped mapped = SolResultMapper.map(result, records);
        return new SolMatchResponse(
                mapped.records(),
                result.matched(),
                result.unexpectedNulls().stream().map(u -> u.location() + ": " + u.reason()).toList(),
                SolMatchService.toSpans(mapped.tags()),
                mapped.records().size(),
                first.truncated() ? records.getLast().timestamp() : null);
    }

    /** Request body for the batch SOL examples endpoint. */
    public record SolExamplesRequest(
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "SOL query string",
                example = "match home_page >> * >> search_page",
                requiredMode = io.swagger.v3.oas.annotations.media.Schema.RequiredMode.REQUIRED)
            @jakarta.validation.constraints.NotBlank String query,
            Instant from,
            Instant to,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Maximum number of entity sequences to scan (default 500, cap 5000)")
            Integer maxSequences,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Maximum example rows to return (default 25, cap 200)")
            Integer exampleLimit,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Values for the query's `param` declarations, by name (a wrong type is 400 ERR_SOL_PARAM)")
            Map<String, Object> params,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Replay speed multiplier for the replayed times (default 1, must be > 0)")
            Double speed,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Only load events of these message types")
            List<String> messageTypes,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Page mode: return one cursor page of rows plus running totals (`maxSequences` and " +
                              "`exampleLimit` are ignored)")
            Boolean paged,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Page mode: the previous response's `nextCursor` (omit for the first page); a cursor " +
                              "of another type, window or message types is 400 ERR_INVALID_CURSOR")
            String cursor,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Page mode: unmatched entities are rows too, after the page's matched ones")
            Boolean includeUnmatched,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Order the scan by a sample of this number instead of by `entity_id`: each number gives " +
                              "another, repeatable order. A page cursor belongs to its sample")
            Integer sample,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Only these entities (at most 20), in this order, matched or not, as examples; the " +
                              "totals cover them alone. The scan and page fields are ignored")
            List<@jakarta.validation.constraints.NotNull String> entityIds
    ) {}

    @Operation(
        operationId = "solExamples",
        summary     = "Run a SOL query across many entity sequences",
        description = "Scans up to `maxSequences` entities of the given type (one ordered event " +
                      "sequence per entity), executes the SOL query against each, and returns " +
                      "aggregate match statistics — total/matched counts and a pattern-ordered " +
                      "sequence model with per-tag hit counts (including implicit Prefix/Suffix " +
                      "and the unnamed gap regions) — plus up to `exampleLimit` example rows. " +
                      "Each example carries the post-pipeline event names and tag spans indexing " +
                      "into them, ready for the examples-pane visualisation. Each example also carries " +
                      "per-pattern-element `segments` with recorded (`originalMs`) and replayed " +
                      "(`replayedMs`, at `speed`) time, the post-pipeline `timestamps` and the totals; " +
                      "model rows carry `kind`, `element`, source range and median/p90 recorded time. " +
                      "Entities are scanned in pages of 100 by `entity_id`, cached for up to " +
                      "`joxette.sol.preview-cache-max-age` (default 60 s; dropped when the type's rows are erased, " +
                      "truncated or retained); `entityTotal` is the number of entities with events in the window " +
                      "and types. With `requestId`, `POST /timeline/requests/{id}/cancel` stops the request. " +
                      "With `paged: true` the request is one cursor page: it scans pages after `cursor` until one " +
                      "holds a row (a matched entity, or any with `includeUnmatched`), 10 pages are scanned or the " +
                      "window ends; `examples` are that page's rows, the totals cover every entity from the start " +
                      "through the last scanned page, and `nextCursor` (omitted after the last page) and " +
                      "`pagesScanned` are added. `sample` scans in another order; `entityIds` returns those " +
                      "entities only."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Aggregate SOL match result"),
        @ApiResponse(responseCode = "503", description = "Cancelled through its requestId (ERR_REQUEST_CANCELLED) or a load timed out"),
        @ApiResponse(responseCode = "400", description = "SOL parse error (ERR_SOL_PARSE), a missing or blank `query` or invalid entity type (ERR_VALIDATION), a page-mode cursor of another query (ERR_INVALID_CURSOR)"),
        @ApiResponse(responseCode = "404", description = "Entity type not found"),
        @ApiResponse(responseCode = "500", description = "Database error")
    })
    @PostMapping(value    = "/entities/{entityType}/sol-examples",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SolMatchService.SolBatchResult solExamples(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "order")
            @PathVariable String entityType,
            @Valid @RequestBody SolExamplesRequest req,
            @Parameter(description = com.joxette.timeline.StreamTimelineController.REQUEST_ID_DESCRIPTION)
            @RequestParam(required = false) String requestId
    ) throws SQLException {
        java.util.UUID id = com.joxette.timeline.StreamTimelineController.parseRequestId(requestId);
        int maxSequences = req.maxSequences() != null
                ? Math.min(req.maxSequences(), 5_000) : SolMatchService.DEFAULT_MAX_SEQUENCES;
        int exampleLimit = req.exampleLimit() != null
                ? Math.min(req.exampleLimit(), 200) : SolMatchService.DEFAULT_EXAMPLE_LIMIT;
        double speed = previewSpeed(req.speed());
        var options = previewOptions(req.from(), req.to(), req.messageTypes(), req.sample());
        var program = com.sol.parser.SolParser.parseProgram(req.query());
        if (req.entityIds() != null && !req.entityIds().isEmpty()) {
            return timelineRequests.run(id, () -> solMatchService.entityExamples(entityType, program, req.params(),
                    options, speed, req.entityIds()));
        }
        if (Boolean.TRUE.equals(req.paged())) {
            boolean includeUnmatched = Boolean.TRUE.equals(req.includeUnmatched());
            return timelineRequests.run(id, () -> solMatchService.previewPage(entityType, req.query(), program, req.params(),
                    options, speed, req.cursor(), includeUnmatched));
        }
        return timelineRequests.run(id, () -> solMatchService.matchAcrossEntities(entityType, program, req.params(),
                options, speed, maxSequences, exampleLimit));
    }

    /** Request body for the SOL table endpoint: the preview's query and window, plus what to group and measure. */
    public record SolGroupsRequest(
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "SOL query string",
                example = "match home_page >> * >> search_page",
                requiredMode = io.swagger.v3.oas.annotations.media.Schema.RequiredMode.REQUIRED)
            @jakarta.validation.constraints.NotBlank String query,
            Instant from,
            Instant to,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Only load events of these message types")
            List<String> messageTypes,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Values for the query's `param` declarations, by name (a wrong type is 400 ERR_SOL_PARAM)")
            Map<String, Object> params,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Replay speed multiplier for the replayed times (default 1, must be > 0)")
            Double speed,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Entity sequences to scan, rounded up to whole pages of 100 (default 500, cap 5000; " +
                              "0 or less scans one page)")
            Integer maxSequences,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "The field to group by, or `#matched`; absent or blank for the default")
            String groupBy,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "A number or duration field to sum and average; absent or blank for none")
            String measure,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Scan pages again that were scanned at least `joxette.sol.preview-cache-max-age` ago " +
                              "(default 60 s) instead of answering from those scans (default false)")
            Boolean refresh,
            @io.swagger.v3.oas.annotations.media.Schema(
                description = "Order the scan by a sample of this number instead of by `entity_id`: each number gives " +
                              "another, repeatable order. A page cursor belongs to its sample")
            Integer sample
    ) {}

    @Operation(
        operationId = "solGroups",
        summary     = "Group the preview's scanned sequences by a field",
        description = "The stream editor's table: runs a SOL query over the sequences of `entityType`, scanned in " +
                      "pages of 100 entities by `entity_id` as the preview (`sol-examples`) does and from the same " +
                      "cache, and returns one row per value of `groupBy` plus the `all` row. The unit is the split " +
                      "piece after `match split` (with no `combine` after it), else the sequence; `empty` counts " +
                      "entities the query left without a unit. `remaining`: scanned entities with an event " +
                      "left after the whole query. A sequence that no filter removed but that has no " +
                      "events left is a unit without times, left out of the medians (null when no unit has one). A " +
                      "`filter MATCHED` after the last `match` is not applied, so the sequences it removes count " +
                      "as unmatched (`matchedFilterSkipped`; `restored` of them). Without " +
                      "`groupBy` the group is the first field the query sets that some unit has and that isn't a " +
                      "duration, else `#matched` when the query has a match, else the first such duration, else " +
                      "`groupBy` is null and only `all` is given. An unknown name " +
                      "gives one group with a null value. In a `number` field, NaN, the infinities and integers " +
                      "beyond 2^53 - 1 are strings. At most 200 `groups` are returned; `other` covers the " +
                      "`otherValues` remaining ones. `hasMore` says entities are left past the scanned pages " +
                      "(`entityTotal` in all). The scan stops before the page that would pass 200,000 units, or that " +
                      "has more than 50,000 itself (`unitLimitReached`; `scanned` says how far it got). Scans are " +
                      "reused while cached; `refresh` repeats the old ones. Nulls are not omitted: `groupBy`, " +
                      "`measure`, `other` and a row's `value`, medians, `sum` and `average` are present as null. With `requestId`, " +
                      "`POST /timeline/requests/{id}/cancel` stops the request."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Grouped sequences"),
        @ApiResponse(responseCode = "503", description = "Cancelled through its requestId (ERR_REQUEST_CANCELLED) or a load timed out"),
        @ApiResponse(responseCode = "400", description = "SOL parse error (ERR_SOL_PARSE) or parameter (ERR_SOL_PARAM), a missing or blank `query`, `speed` of 0 or less or invalid entity type (ERR_VALIDATION)"),
        @ApiResponse(responseCode = "404", description = "Entity type not found"),
        @ApiResponse(responseCode = "500", description = "Database error")
    })
    @PostMapping(value    = "/entities/{entityType}/sol-groups",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SolMatchService.SolGroupsResult solGroups(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true, example = "order")
            @PathVariable String entityType,
            @Valid @RequestBody SolGroupsRequest req,
            @Parameter(description = com.joxette.timeline.StreamTimelineController.REQUEST_ID_DESCRIPTION)
            @RequestParam(required = false) String requestId
    ) throws SQLException {
        java.util.UUID id = com.joxette.timeline.StreamTimelineController.parseRequestId(requestId);
        int maxSequences = req.maxSequences() != null
                ? Math.min(req.maxSequences(), 5_000) : SolMatchService.DEFAULT_MAX_SEQUENCES;
        double speed = previewSpeed(req.speed());
        var options = previewOptions(req.from(), req.to(), req.messageTypes(), req.sample());
        var program = com.sol.parser.SolParser.parseProgram(req.query());
        return timelineRequests.run(id, () -> solMatchService.groups(entityType, req.query(), program, req.params(),
                options, speed, maxSequences, req.groupBy(), req.measure(), Boolean.TRUE.equals(req.refresh())));
    }

    /** A SOL preview request's speed: 1 when absent. */
    private static double previewSpeed(Double requested) {
        double speed = requested != null ? requested : 1.0;
        if (!(speed > 0) || !Double.isFinite(speed)) {
            throw com.joxette.api.error.ValidationException.field("speed", "must be greater than 0");
        }
        return speed;
    }

    /** What a SOL preview request loads; an empty type list means every type. */
    private static com.joxette.streams.StreamSequenceLoader.LoadOptions previewOptions(
            Instant from, Instant to, List<String> messageTypes, Integer sample) {
        return new com.joxette.streams.StreamSequenceLoader.LoadOptions(
                from, to, messageTypes == null || messageTypes.isEmpty() ? null : messageTypes, sample);
    }

    // =========================================================================
    // SOL wiring helpers
    // =========================================================================

    /**
     * Applies a SOL query to the entity's event sequence and returns a
     * {@link SolProcessed} result whose shape depends on {@code solOutput}.
     *
     * <ul>
     *   <li>{@code EVENTS} — only the events surviving the SOL pipeline</li>
     *   <li>{@code ANNOTATED} — all events with SOL match-tag headers injected</li>
     *   <li>{@code SUMMARY} — match metadata only, no events (empty list)</li>
     * </ul>
     */
    private SolProcessed applySol(
            String entityType, String entityId,
            String sol, SolOutput solOutput,
            Instant from, Instant to
    ) throws SQLException {
        SolMatchService.SolMatchResult result = switch (solOutput) {
            case ANNOTATED -> solMatchService.annotate(entityType, entityId, sol, from, to);
            case EVENTS, SUMMARY -> solMatchService.match(entityType, entityId, sol, from, to);
        };
        PagedResponse.SolSummary summary = toSolSummary(result);
        List<EntityRecord> records = solOutput == SolOutput.SUMMARY ? List.of() : result.records();
        return new SolProcessed(records, summary);
    }

    private static PagedResponse.SolSummary toSolSummary(SolMatchService.SolMatchResult r) {
        Map<String, PagedResponse.TagSpan> spans = new LinkedHashMap<>();
        r.tags().forEach((name, span) -> spans.put(name, new PagedResponse.TagSpan(span.from(), span.to())));
        return new PagedResponse.SolSummary(r.matched(), spans, r.sequenceLength(), r.unexpectedNulls());
    }

    private record SolProcessed(List<EntityRecord> records, PagedResponse.SolSummary summary) {}

    /**
     * Loads the entity's full event sequence (applying {@code lastN} / {@code dedup}
     * if requested) and folds it into a {@link StateFoldService.StateResult}.
     */
    private StateFoldService.StateResult applyStateFold(
            String entityType, String entityId,
            Instant from, Instant to,
            List<String> messageTypes,
            Integer lastN, DedupPolicy dedup,
            StateFoldStrategy stateFold
    ) throws SQLException {
        List<EntityRecord> records;
        if (lastN != null) {
            records = entityService.queryEntityEvents(
                    entityType, entityId, null, null, lastN, null,
                    TransformPipeline.IDENTITY, "", Order.ASC, messageTypes, lastN, dedup).data();
        } else {
            List<EntityRecord> all = new ArrayList<>();
            entityService.streamEntityEvents(entityType, entityId, from, to,
                    all::add, TransformPipeline.IDENTITY, "", Order.ASC);
            records = all;
        }
        return stateFoldService.fold(records, stateFold);
    }

    /**
     * Loads the entity's full event sequence (applying {@code lastN} / {@code dedup}
     * if requested) and annotates each event with change metadata.
     */
    private List<DiffRecord> applyDiff(
            String entityType, String entityId,
            Instant from, Instant to,
            List<String> messageTypes,
            Integer lastN, DedupPolicy dedup
    ) throws SQLException {
        List<EntityRecord> records;
        if (lastN != null) {
            records = entityService.queryEntityEvents(
                    entityType, entityId, null, null, lastN, null,
                    TransformPipeline.IDENTITY, "", Order.ASC, messageTypes, lastN, dedup).data();
        } else {
            List<EntityRecord> all = new ArrayList<>();
            entityService.streamEntityEvents(entityType, entityId, from, to,
                    all::add, TransformPipeline.IDENTITY, "", Order.ASC);
            records = all;
        }
        return diffService.diff(records);
    }

    /**
     * Loads the full (unpagianted) event sequence for an entity, honouring
     * {@code lastN} and {@code dedup} when set. Used by timeline and portrait
     * paths that need the complete list before aggregating.
     */
    private List<EntityRecord> loadAllRecords(
            String entityType, String entityId,
            Instant from, Instant to,
            List<String> messageTypes,
            Integer lastN, DedupPolicy dedup
    ) throws SQLException {
        if (lastN != null) {
            return entityService.queryEntityEvents(
                    entityType, entityId, null, null, lastN, null,
                    TransformPipeline.IDENTITY, "", Order.ASC, messageTypes, lastN, dedup).data();
        }
        List<EntityRecord> all = new ArrayList<>();
        entityService.streamEntityEvents(entityType, entityId, from, to,
                all::add, TransformPipeline.IDENTITY, "", Order.ASC);
        return all;
    }

    private static EntityRecord cassetteToEntity(CassetteRecord r, String entityId) {
        return cassetteToEntity(r, entityId, null);
    }

    private static EntityRecord cassetteToEntity(CassetteRecord r, String entityId, String typeField) {
        String messageType = r.messageType();
        // When the general cassette has no message_type matchers configured,
        // fall back to extracting the event name from the value JSON payload.
        if (messageType == null && typeField != null && r.value() != null) {
            messageType = extractTypeFromValue(r.value(), typeField);
        }
        return new EntityRecord(entityId, messageType, r.topic(),
                r.partition(), r.offset(), r.timestamp(), r.recordedAt(),
                r.key(), r.value(), r.headers());
    }

    private static final tools.jackson.databind.ObjectMapper TYPE_FIELD_JSON = new tools.jackson.databind.ObjectMapper();

    private static String extractTypeFromValue(String base64Value, String fieldPath) {
        try {
            byte[] bytes = java.util.Base64.getUrlDecoder().decode(base64Value);
            tools.jackson.databind.JsonNode node =
                    TYPE_FIELD_JSON.readTree(bytes);
            for (String part : fieldPath.split("\\.")) {
                if (node == null || !node.isObject()) return null;
                node = node.get(part);
            }
            return (node != null && node.isTextual()) ? node.asText() : null;
        } catch (Exception e) {
            return null;
        }
    }

    // =========================================================================
    // Sunburst sequence hierarchy
    // =========================================================================

    @Operation(
        operationId = "buildEntitySunburst",
        summary     = "Build sunburst hierarchy for an entity type",
        description = "Loads event sequences for all known entities of the given type, " +
                      "builds a prefix-tree hierarchy (root = start, each ring = one event step, " +
                      "arc angle ∝ sequence count), and returns it for D3 sunburst rendering. " +
                      "Up to `maxEntities` (default 500) entities are included. " +
                      "Up to `maxSteps` (default 8) events per sequence are considered."
    )
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Sunburst hierarchy"),
        @ApiResponse(responseCode = "400", description = "Invalid entity type"),
        @ApiResponse(responseCode = "500", description = "Database error")
    })
    @PostMapping(value    = "/entities/{entityType}/sunburst",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public SunburstService.SunburstResponse buildSunburst(
            @Parameter(description = "Entity type name (must match `[a-z][a-z0-9_]*`)", required = true)
            @PathVariable String entityType,
            @Valid @RequestBody SunburstService.SunburstRequest req
    ) throws SQLException {
        return sunburstService.build(entityType, req);
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    /** Mints a fresh UUID string to identify this replay session. */
    private static String newReplayId() {
        return UUID.randomUUID().toString();
    }

    /**
     * Resolves {@code start_at} / {@code start_delay_ms} to an absolute {@link Instant}.
     *
     * @return the resolved start time, or {@code null} if neither parameter was supplied
     */
    private Instant resolveScheduledAt(Instant startAt, Long startDelayMs) {
        if (startAt != null && startDelayMs != null) {
            throw new ValidationException(
                    "Specify at most one of start_at and start_delay_ms");
        }
        if (startAt != null) return startAt;
        if (startDelayMs != null) {
            if (startDelayMs < 0) {
                throw ValidationException.field("start_delay_ms", "must be non-negative");
            }
            return Instant.now().plusMillis(startDelayMs);
        }
        return null;
    }

    /**
     * Parses the {@code transform} query parameter (URL-decoded JSON array) or resolves a
     * {@code transform_preset} name, validates the step count cap and JSONPath expressions
     * inside {@link FilterDropStep}s, and returns the resulting step list.
     *
     * <p>At most one of {@code transformJson} and {@code transformPreset} may be non-null.
     * Both null means no user steps (metadata-only pipeline).
     */
    private List<TransformStep> resolveTransformSteps(String transformJson, String transformPreset) {
        if (transformJson != null && transformPreset != null) {
            throw new ValidationException(
                    "Specify at most one of transform and transform_preset");
        }
        if (transformPreset != null) {
            TransformPreset preset = presetRepository.findByName(transformPreset)
                    .orElseThrow(() -> ResourceNotFoundException.transformPreset(transformPreset));
            return validated(preset.steps());
        }
        if (transformJson != null && !transformJson.isBlank()) {
            return validated(parseTransformJson(transformJson));
        }
        return List.of();
    }

    /**
     * Same as {@link #resolveTransformSteps(String, String)} but accepts the inline step
     * list directly (from a POST body) instead of a JSON string.
     */
    private List<TransformStep> resolveTransformStepsFromBody(
            List<TransformStep> inlineSteps, String transformPreset) {
        if (inlineSteps != null && !inlineSteps.isEmpty() && transformPreset != null) {
            throw new ValidationException(
                    "Specify at most one of transform and transform_preset");
        }
        if (transformPreset != null) {
            TransformPreset preset = presetRepository.findByName(transformPreset)
                    .orElseThrow(() -> ResourceNotFoundException.transformPreset(transformPreset));
            return validated(preset.steps());
        }
        if (inlineSteps != null && !inlineSteps.isEmpty()) {
            return validated(inlineSteps);
        }
        return List.of();
    }

    /** Deserialises a JSON array string into a {@code List<TransformStep>} using Jackson. */
    private List<TransformStep> parseTransformJson(String json) {
        try {
            return objectMapper.readValue(json,
                    objectMapper.getTypeFactory()
                            .constructCollectionType(List.class, TransformStep.class));
        } catch (JacksonException e) {
            throw new ValidationException("Invalid transform steps: " + e.getOriginalMessage());
        }
    }

    /**
     * Validates a step list: enforces the max-step cap and eagerly checks every step's
     * field-path / template syntax so malformed input fails fast with 400 before any
     * stream starts, instead of silently no-op'ing (JsonStepHelper-style paths) or being
     * caught only when a matching record happens to execute the step
     * ({@code $.value.*} JSONPath fragments).
     */
    private List<TransformStep> validated(List<TransformStep> steps) {
        int max = properties.getReplay().getMaxTransformSteps();
        if (steps.size() > max) {
            throw new ValidationException(
                    "Transform pipeline exceeds the maximum of " + max + " steps");
        }
        for (TransformStep step : steps) {
            validateStep(step);
        }
        return steps;
    }

    private void validateStep(TransformStep step) {
        if (step instanceof GuardedStep gs) {
            // TransformStepDeserializer transparently wraps ANY step whose JSON carries a
            // "when" field in a GuardedStep — including steps nested inside a
            // ConditionalStep's then_steps/else_steps. Unwrap and validate both the guard
            // predicate itself and the delegate step's own real execution path, recursively,
            // so a guarded step can't sail through unvalidated.
            validatePredicateJsonPaths(gs.when());
            validateStep(gs.delegate());
        } else if (step instanceof FilterDropStep fds) {
            validatePredicateJsonPaths(fds.predicate());
        } else if (step instanceof ConditionalStep cs) {
            validatePredicateJsonPaths(cs.condition());
            for (TransformStep s : cs.thenSteps()) validateStep(s);
            for (TransformStep s : cs.elseSteps()) validateStep(s);
        } else if (step instanceof RenameFieldStep rfs) {
            validateJsonStepHelperPath("rename_field.source", rfs.source());
        } else if (step instanceof MergePatchStep mps) {
            validateJsonStepHelperPath("merge_patch.target", mps.target());
        } else if (step instanceof AddComputedFieldStep acfs) {
            validateJsonStepHelperPath("add_computed_field.target", acfs.target());
            String expr = acfs.expression();
            if (!"REPLAY_SEQUENCE".equals(expr) && !"NOW_EPOCH_MS".equals(expr) && !"NOW_ISO".equals(expr)) {
                validateJsonStepHelperPath("add_computed_field.expression", expr);
            }
        } else if (step instanceof CopyToHeaderStep cths) {
            validateValueJsonPath("copy_to_header.source", cths.source());
        } else if (step instanceof RedirectTopicStep rts) {
            validateTemplatePlaceholders("redirect_topic.topic", rts.topic());
        } else if (step instanceof GapTransformStep gts) {
            validateGapSelector(gts.select());
        } else if (step instanceof DeleteFieldStep dfs) {
            validateJsonStepHelperPath("delete_field.target", dfs.target());
        } else if (step instanceof FlattenFieldStep ffs) {
            validateJsonStepHelperPath("flatten_field.source", ffs.source());
        } else if (step instanceof KeyFromValueStep kfvs) {
            validateJsonStepHelperPath("key_from_value.expression", kfvs.expression());
        } else if (step instanceof RemapKeyStep rks) {
            validateTemplatePlaceholders("remap_key.value", rks.value());
        }
    }

    /** JsonStepHelper-style paths (see {@code JsonStepHelper#parentAndLeaf}): must start with {@code "$."}. */
    private void validateJsonStepHelperPath(String stepField, String path) {
        if (path != null && !path.startsWith("$.")) {
            throw new ValidationException(
                    "Invalid path in " + stepField + " '" + path + "': must start with '$.'");
        }
    }

    /** {@code $.value.*} fragments (see {@code TransformPipeline#extractField}): must compile as JSONPath. */
    private void validateValueJsonPath(String stepField, String path) {
        if (path != null && path.startsWith("$.value")) {
            String jsonPath = "$" + path.substring("$.value".length());
            try {
                JsonPath.compile(jsonPath);
            } catch (InvalidPathException e) {
                throw new ValidationException(
                        "Invalid JSONPath in " + stepField + " '" + path + "': " + e.getMessage());
            }
        }
    }

    private static final java.util.regex.Pattern TEMPLATE_VAR =
            java.util.regex.Pattern.compile("\\$\\{([^}]+)\\}");

    private void validateTemplatePlaceholders(String stepField, String template) {
        if (template == null || !template.contains("${")) return;
        java.util.regex.Matcher m = TEMPLATE_VAR.matcher(template);
        while (m.find()) {
            validateValueJsonPath(stepField, m.group(1));
        }
    }

    private void validatePredicateJsonPaths(Predicate predicate) {
        if (predicate == null) return;
        if (predicate instanceof Predicate.Leaf leaf) {
            validateValueJsonPath("predicate.field", leaf.field());
        } else if (predicate instanceof Predicate.And and) {
            and.predicates().forEach(this::validatePredicateJsonPaths);
        } else if (predicate instanceof Predicate.Or or) {
            or.predicates().forEach(this::validatePredicateJsonPaths);
        } else if (predicate instanceof Predicate.Not not) {
            validatePredicateJsonPaths(not.predicate());
        }
    }

    private void validateGapSelector(GapSelector selector) {
        if (selector == null) return;
        validateMessagePattern(selector.after());
        validateMessagePattern(selector.before());
    }

    private void validateMessagePattern(MessagePattern pattern) {
        if (pattern == null) return;
        validatePredicateJsonPaths(pattern.predicate());
        if (pattern.quantifier() instanceof MessagePattern.Quantifier.FirstAfter fa) {
            validateMessagePattern(fa.after());
        }
    }

    /**
     * Builds the JSON payload for an SSE {@code transform} preamble event.
     * Format: {@code {"stepCount":N,"presetName":"name"}} (presetName omitted when null).
     */
    private String buildTransformEventJson(List<TransformStep> steps, String presetName) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("stepCount", steps.size());
        if (presetName != null) payload.put("presetName", presetName);
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JacksonException e) {
            return "{\"stepCount\":" + steps.size() + "}";
        }
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JacksonException e) {
            return "{}";
        }
    }

    /**
     * Builds the first NDJSON line emitted when a transform pipeline is active.
     * Format: {@code {"event":"transform","stepCount":N,"presetName":"name"}}.
     */
    private String buildTransformNdjsonLine(List<TransformStep> steps, String presetName) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("event", "transform");
        payload.put("stepCount", steps.size());
        if (presetName != null) payload.put("presetName", presetName);
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JacksonException e) {
            return "{\"event\":\"transform\",\"stepCount\":" + steps.size() + "}";
        }
    }

}
