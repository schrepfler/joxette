package com.joxette.timeline;

import com.joxette.api.error.RequestCancelledException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.Parameters;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import com.joxette.config.JoxetteProperties;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import tools.jackson.databind.ObjectMapper;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;

@Tag(name = "Stream Timeline", description = "Density, events and live follow over recorded topics or one entity, "
        + "for the unified stream timeline. Reads the cassettes on a duplicated connection with a 10 s timeout.")
@RestController
@RequestMapping("/timeline")
public class StreamTimelineController {

    private final StreamService service;
    private final StreamFollowService follow;
    private final BackgroundTaskRegistry tasks;

    private final JoxetteProperties properties;
    private final ObjectMapper json;
    private final TimelineRequests requests;
    /** Null: cancellations are not counted (tests). */
    private final JoxetteMetrics metrics;

    /**
     * The request id parameter of the cancellable reads: a query parameter, not a header, so a cross-origin GET stays
     * CORS-simple (no preflight per URL).
     */
    public static final String REQUEST_ID_PARAM = "requestId";
    public static final String REQUEST_ID_DESCRIPTION = "Optional UUID naming this request, so the client can cancel it "
            + "with POST /timeline/requests/{id}/cancel (then 503 ERR_REQUEST_CANCELLED). Malformed: 400; one already in use: 409. "
            + "Not part of the query: leave it out of cache keys.";

    /** Server-Timing off. */
    public StreamTimelineController(StreamService service, StreamFollowService follow, BackgroundTaskRegistry tasks) {
        this(service, follow, tasks, new JoxetteProperties(), null);
    }

    public StreamTimelineController(StreamService service, StreamFollowService follow, BackgroundTaskRegistry tasks,
                                    JoxetteProperties properties, ObjectMapper json) {
        this(service, follow, tasks, properties, json, new TimelineRequests(), null);
    }

    @Autowired
    public StreamTimelineController(StreamService service, StreamFollowService follow, BackgroundTaskRegistry tasks,
                                    JoxetteProperties properties, ObjectMapper json, TimelineRequests requests,
                                    JoxetteMetrics metrics) {
        this.service = service;
        this.follow = follow;
        this.tasks = tasks;
        this.properties = properties;
        this.json = json;
        this.requests = requests;
        this.metrics = metrics;
    }

    /**
     * {@link #timed} under the request's cancel token when the client named the request ({@code requestId} parameter): registered
     * for the call, bound for {@link StreamQueryExecutor}, independent of Server-Timing. A cancelled request ends as
     * {@link RequestCancelledException} (503) and is counted per {@code endpoint}.
     */
    private <T> ResponseEntity<?> respond(String endpoint, String requestId, Supplier<T> call)
            throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        UUID id = parseRequestId(requestId);
        try {
            return requests.run(id, () -> timed(call));
        } catch (RequestCancelledException e) {
            if (metrics != null) metrics.timelineRequestsCancelled(endpoint).increment();
            throw e;
        }
    }

    /** Null when absent; a UUID that round-trips through {@link UUID#fromString}, else 400. */
    public static UUID parseRequestId(String value) {
        if (value == null) return null;
        try {
            UUID id = UUID.fromString(value);
            if (id.toString().equalsIgnoreCase(value)) return id;
        } catch (IllegalArgumentException ignored) {
            // falls through to the 400
        }
        throw ValidationException.field(REQUEST_ID_PARAM, "must be a UUID");
    }

    /**
     * Flag off: the DTO as ever (Spring serializes it). Flag on: runs the call under a {@link RequestTiming}, serializes the
     * body itself with the application mapper (same bytes Spring would write) and adds {@code Server-Timing}. Errors
     * propagate untouched.
     */
    private <T> ResponseEntity<?> timed(Supplier<T> call) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        // json == null: the 3-argument constructor (no mapper), which never times.
        if (!properties.getTimeline().isServerTiming() || json == null) return ResponseEntity.ok(call.get());
        requireJsonAcceptable();
        RequestTiming timing = new RequestTiming();
        T body = RequestTiming.measure(timing, call);
        long t0 = System.nanoTime();
        byte[] bytes = json.writeValueAsBytes(body);
        timing.setSerialize(Duration.ofNanos(System.nanoTime() - t0));
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .header("Server-Timing", timing.header())
                .body(bytes);
    }

    /** The flag-on path writes bytes itself, so repeat the 406 Spring's negotiation gives a request that excludes JSON. */
    private static void requireJsonAcceptable() throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        if (!(org.springframework.web.context.request.RequestContextHolder.getRequestAttributes()
                instanceof org.springframework.web.context.request.ServletRequestAttributes attrs)) return;
        java.util.Enumeration<String> accepts = attrs.getRequest().getHeaders(HttpHeaders.ACCEPT);
        if (accepts == null || !accepts.hasMoreElements()) return;
        java.util.List<MediaType> acceptable = MediaType.parseMediaTypes(java.util.Collections.list(accepts));
        if (acceptable.stream().noneMatch(m -> m.isCompatibleWith(MediaType.APPLICATION_JSON))) {
            throw new org.springframework.web.HttpMediaTypeNotAcceptableException(java.util.List.of(MediaType.APPLICATION_JSON));
        }
    }

    @Operation(summary = "Event counts per lane, colour and bucket",
            description = "Top 50 lanes: pinned first, then kept lanes with events, then by count; plus an `other` lane. step >= 1 s; at most 2000 buckets (400 otherwise). "
                    + "Bucket t is epoch milliseconds; empty buckets are omitted.")
    @Parameters({
            @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide|only>:<key>:<value>; hide and only apply (only values of one key are OR-ed, keys AND-ed); "
                    + "filter=dim:… is accepted but ignored (dim chips go in `dim=` on /events and /follow)",
                    array = @ArraySchema(schema = @Schema(type = "string"))),
            @Parameter(in = ParameterIn.QUERY, name = "pinned", description = "Repeatable lane value that is always returned",
                    array = @ArraySchema(schema = @Schema(type = "string"))),
            @Parameter(in = ParameterIn.QUERY, name = "keep", description = "Repeatable lane value ranked ahead of the other unpinned lanes when it has events "
                    + "in the window (no events: no slot, not returned; returned with pinned=false). Distinct pinned and keep values at most 50 (400 on keep). "
                    + "The UI sends the lanes it shows once a chunk of a view folds lanes into `other`, so every chunk cuts lanes the same way",
                    array = @ArraySchema(schema = @Schema(type = "string")))
    })
    @GetMapping("/density")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = DensityResponse.class)))
    public ResponseEntity<?> density(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @Parameter(description = "topic | partition | messageType | header:<key> | json:<path> | entity:<type> | matcher:<type>. "
                    + "matcher:<type> (topics only): the id of the matcher that produced the event's <type> id, from the metadata index; (none) for every event unless joxette.index.enabled and joxette.index.read-enabled are both on") @RequestParam(required = false) String lanesBy,
            @Parameter(description = "Same dimensions as lanesBy, entity:<type> and matcher:<type> included; optional") @RequestParam(required = false) String colourBy,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @Parameter(description = REQUEST_ID_DESCRIPTION) @RequestParam(required = false) String requestId,
            @Parameter(description = "Bucket width in seconds (>= 1)") @RequestParam long step,
            HttpServletRequest request) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        StreamQuery q = StreamQuery.of(topics, entity, entityType, lanesBy, colourBy,
                request.getParameterValues("filter"), request.getParameterValues("pinned"), request.getParameterValues("keep"),
                null, from, to);
        return respond("density", requestId, () -> service.density(q, step));
    }

    @Operation(summary = "Events in time order, paged",
            description = "At most 2000 per page; pass cursor back for the next page. find = key:<v> | entity:<id> | text:<v> | json:<path>:<v>.")
    @Parameters({
            @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide|only>:<key>:<value>; hide and only apply (only values of one key are OR-ed, keys AND-ed); "
                    + "filter=dim:… is accepted but ignored (dim chips go in `dim=` on /events and /follow)",
                    array = @ArraySchema(schema = @Schema(type = "string"))),
            @Parameter(in = ParameterIn.QUERY, name = "dim", description = "Repeatable <key>:<value> dim chip (filter keys and limits). "
                    + "Selects nothing: each event gets `dimmed`, true when it misses any chip; a JSON chip on a value that is not JSON counts as a match",
                    array = @ArraySchema(schema = @Schema(type = "string")))
    })
    @GetMapping("/events")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = StreamEventPage.class)))
    public ResponseEntity<?> events(
            @RequestParam(required = false) String topics,
            @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @RequestParam(required = false) String lanesBy,
            @RequestParam(required = false) String colourBy,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "2000") int limit,
            @RequestParam(required = false) String cursor,
            @Parameter(description = REQUEST_ID_DESCRIPTION) @RequestParam(required = false) String requestId,
            @RequestParam(required = false) String find,
            HttpServletRequest request) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        StreamQuery q = StreamQuery.of(topics, entity, entityType, lanesBy, colourBy, request.getParameterValues("filter"), null,
                request.getParameterValues("dim"), from, to);
        return respond("events", requestId, () -> service.events(q, limit, cursor, StreamFind.parse(find)));
    }

    @Operation(summary = "JSON paths detected in recent values",
            description = "Samples the newest `sample` values (default 2000, max 5000) in [from, to). Paths: depth <= 6, at most 200, "
                    + "only the $.a.b[0] subset; arrays by their first element. Also returns the entity types routed from the source "
                    + "topics and whether any sampled row has a message type (the UI's default grouping).")
    @GetMapping("/fields")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = FieldsResponse.class)))
    public ResponseEntity<?> fields(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @Parameter(description = "Rows to sample, newest first (1-5000)")
            @RequestParam(defaultValue = "" + StreamLimits.DEFAULT_FIELDS_SAMPLE) int sample,
            @Parameter(description = REQUEST_ID_DESCRIPTION) @RequestParam(required = false) String requestId) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        return respond("fields", requestId, () -> service.fields(StreamQuery.of(topics, entity, entityType, null, null, null, null, from, to), sample));
    }

    @Operation(summary = "Most common values of one dimension",
            description = "dim = topic | partition | messageType | key | header:<k> | json:<path> | entity:<type> | matcher:<type>. "
                    + "matcher:<type> (topics only): the id of the matcher that produced the event's <type> id, from the metadata index; (none) for every event unless joxette.index.enabled and joxette.index.read-enabled are both on. "
                    + "Top `limit` values (default 50, max 200) by count in [from, to); `prefix` is a case-sensitive prefix.")
    @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide|only>:<key>:<value>; hide and only apply (only values of one key are OR-ed, keys AND-ed); "
                    + "filter=dim:… is accepted but ignored (dim chips go in `dim=` on /events and /follow)",
            array = @ArraySchema(schema = @Schema(type = "string")))
    @GetMapping("/values")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = ValuesResponse.class)))
    public ResponseEntity<?> values(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @Parameter(description = "The dimension whose values are listed. (On /events and /follow, `dim` is a dim chip instead.)")
            @RequestParam String dim,
            @RequestParam(required = false) String prefix,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @Parameter(description = REQUEST_ID_DESCRIPTION) @RequestParam(required = false) String requestId,
            @RequestParam(defaultValue = "" + StreamLimits.DEFAULT_VALUES) int limit,
            HttpServletRequest request) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        StreamQuery q = StreamQuery.of(topics, entity, entityType, null, null, request.getParameterValues("filter"), null, from, to);
        return respond("values", requestId, () -> service.values(q.source(), StreamDimension.filterKey(dim, "dim"), q.filters(), prefix, limit, from, to));
    }

    @Operation(summary = "Header keys in a source's rows",
            description = "Without q: the newest 2000 rows of [from, to) (the /fields sample). With q: every row of the window, "
                    + "keys containing q case-insensitively (%, _ and \\ match themselves). Top `limit` keys (default 20, 1-50) "
                    + "by rows carrying them, then key, with the share of rows read carrying each, its distinct values "
                    + "(capped at 1000) and up to 5 values of at most 128 characters.")
    @GetMapping("/header-keys")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = HeaderKeysResponse.class)))
    public ResponseEntity<?> headerKeys(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @Parameter(description = "Case-insensitive substring of the key, at most 128 characters; scans every row of the window")
            @RequestParam(required = false) String q,
            @Parameter(description = "Keys to return (1-50)")
            @RequestParam(defaultValue = "" + StreamLimits.DEFAULT_HEADER_KEYS) int limit,
            @Parameter(description = REQUEST_ID_DESCRIPTION) @RequestParam(required = false) String requestId) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        return respond("header-keys", requestId, () -> service.headerKeys(StreamQuery.of(topics, entity, entityType, null, null, null, null, from, to), q, limit));
    }

    @Operation(summary = "Names for a matcher:<type> dimension",
            description = "The matcher ids the source topics' metadata-index stamps record for entity type `type`, with each "
                    + "matcher's current name and its position in the newest stamp that lists it (the stamp the recorder "
                    + "writes today first, then the most recently registered ones). `label` is what to show for the "
                    + "dimension's value: the name, or #<position> (1-based) when the matcher is unnamed or deleted. "
                    + "Empty unless joxette.index.enabled and joxette.index.read-enabled are both on (the dimension is then "
                    + "(none) for every event).")
    @GetMapping("/matchers")
    public MatchersResponse matchers(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam String topics,
            @Parameter(description = "The entity type of the matcher:<type> dimension") @RequestParam String type) {
        return service.matchers(StreamSource.parse(topics, null, null), type);
    }

    @Operation(summary = "The recorded time span of a source",
            description = "First and last Kafka timestamps of the source's recorded rows, for fitting the view; "
                    + "both null when it has none. Same source params and checks as the other timeline reads.")
    @GetMapping("/range")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = StreamRange.class)))
    public ResponseEntity<?> range(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = REQUEST_ID_DESCRIPTION) @RequestParam(required = false) String requestId,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType) throws org.springframework.web.HttpMediaTypeNotAcceptableException {
        return respond("range", requestId, () -> service.range(StreamSource.parse(topics, entity, entityType)));
    }

    @Operation(summary = "One event's full value and headers",
            description = "Looks the record up by (topic, partition, offset) within a second of its Kafka timestamp `at`, "
                    + "on the timeline's own connections. 404 when it is not there. "
                    + "`metadata` is the stored metadata index (entities, matched, fields, stamp, skipped) or null.")
    @GetMapping("/record")
    public StreamRecord record(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @Parameter(description = "The event's topic; for a topics source, one of them") @RequestParam String topic,
            @RequestParam int partition,
            @RequestParam long offset,
            @Parameter(description = "The event's Kafka timestamp (ISO-8601)") @RequestParam Instant at) {
        return service.record(StreamSource.parse(topics, entity, entityType), topic, partition, offset, at);
    }

    @Operation(summary = "Cancel a timeline read",
            description = "Cancels the running density, events, values, range, fields or header-keys request, SOL "
                    + "preview (POST /cassettes/entities/{type}/sol-examples or sol-groups) or field hints request (GET "
                    + "/cassettes/entities/{type}/sol-hints), sent with requestId={id}; it then "
                    + "ends with 503 ERR_REQUEST_CANCELLED. No body. Always 204: unknown, "
                    + "finished and malformed ids are ignored. Needs no X-API-Key (the id is an unguessable UUID known "
                    + "only to its requester, and cancelling only aborts a read; see docs/security.md).")
    @ApiResponse(responseCode = "204", description = "Always, whether or not a request was cancelled")
    @PostMapping("/requests/{id}/cancel")
    public ResponseEntity<Void> cancelRequest(@PathVariable String id) {
        UUID parsed;
        try {
            parsed = parseRequestId(id);
        } catch (ValidationException malformed) {
            return ResponseEntity.noContent().build();
        }
        requests.cancel(parsed);
        return ResponseEntity.noContent().build();
    }

    @Operation(summary = "Live events for every lane of a source (SSE)",
            description = "event: event (StreamEvent), event: lane-status ({topic, state}), event: unavailable ({detail}), "
                    + "event: available ({}); heartbeats are comments. Starts at the moment of connection; fill gaps with /timeline/events.")
    @Parameters({
            @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide|only>:<key>:<value>; hide and only apply (only values of one key are OR-ed, keys AND-ed); "
                    + "filter=dim:… is accepted but ignored (dim chips go in `dim=` on /events and /follow)",
                    array = @ArraySchema(schema = @Schema(type = "string"))),
            @Parameter(in = ParameterIn.QUERY, name = "dim", description = "Repeatable <key>:<value> dim chip (filter keys and limits). "
                    + "Selects nothing: each event gets `dimmed`, true when it misses any chip; a JSON chip on a value that is not JSON counts as a match",
                    array = @ArraySchema(schema = @Schema(type = "string")))
    })
    @ApiResponse(responseCode = "200", description = "SSE stream; lane-status events carry a LaneStatus",
            content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE, schema = @Schema(implementation = LaneStatus.class)))
    @GetMapping(value = "/follow", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter follow(
            @RequestParam(required = false) String topics,
            @RequestParam(required = false) String entity,
            @Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType,
            @RequestParam(required = false) String lanesBy,
            @RequestParam(required = false) String colourBy,
            HttpServletRequest request) {
        StreamQuery q = StreamQuery.forFollow(topics, entity, entityType, lanesBy, colourBy, request.getParameterValues("filter"),
                request.getParameterValues("dim"));
        SseEmitter emitter = new SseEmitter(0L);
        SseEventWriter writer = new SseEventWriter(emitter, tasks, "stream-follow-writer",
                () -> new UpstreamUnavailableException("live streams are shutting down"));
        StreamFollowSession session;
        try {
            session = follow.open(q, writer);
        } catch (RuntimeException e) {
            writer.close();
            throw e;
        }
        emitter.onCompletion(session::close);
        emitter.onTimeout(session::close);
        emitter.onError(t -> session.close());
        return emitter;
    }
}
