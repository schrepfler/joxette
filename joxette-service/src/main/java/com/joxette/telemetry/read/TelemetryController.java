package com.joxette.telemetry.read;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Tag(name = "Telemetry",
     description = "Metric series, traces and the flow map, read from the joxette-telemetry lake over Quack. "
             + "Every endpoint answers 503 (ERR_UPSTREAM_UNAVAILABLE) when telemetry reads are disabled or the lake is unreachable.")
@RestController
@RequestMapping("/telemetry")
public class TelemetryController {

    private final TelemetryQueryService queries;
    private final TelemetryLiveHub hub;
    private final ObjectMapper json;
    private final BackgroundTaskRegistry tasks;

    public TelemetryController(TelemetryQueryService queries, TelemetryLiveHub hub, ObjectMapper json,
                               BackgroundTaskRegistry tasks) {
        this.queries = queries;
        this.hub = hub;
        this.json = json;
        this.tasks = tasks;
    }

    @Operation(summary = "Metric time series",
               description = "Buckets aggregated with time_bucket. Counters: per-second rate. Gauges: avg/min/max per series, combined across matching series by agg (sum, avg or max; default avg). "
                       + "agg applies to gauges only: counters always sum per-series rates and histograms stay the pooled mean. "
                       + "Histograms: mean. Empty buckets have value null (a gap, never 0). from/to are aligned to the step. "
                       + "step >= 10 s and at most 2000 points, otherwise 400.")
    @GetMapping("/metrics/series")
    public MetricSeries series(
            @Parameter(description = "Metric name, e.g. joxette.messages.written") @RequestParam(required = false) String name,
            @Parameter(description = "key=value pairs separated by commas; key 'instance' filters on service.instance.id")
            @RequestParam(required = false) String tags,
            @Parameter(description = "Window start, ISO-8601") @RequestParam(required = false) Instant from,
            @Parameter(description = "Window end, ISO-8601") @RequestParam(required = false) Instant to,
            @Parameter(description = "Bucket width in seconds, >= 10") @RequestParam(required = false) Long step,
            @Parameter(description = "How a gauge combines several matching series: sum, avg (default) or max. Ignored for counters and histograms")
            @RequestParam(required = false) String agg) {
        return queries.series(MetricSeriesQuery.of(name, tags, from, to, step, agg));
    }

    @Operation(summary = "Root spans in a window", description = "Newest first. runId is joxette.run.id on maintenance spans. The window is at most 7 days, otherwise 400.")
    @GetMapping("/traces")
    public List<TraceSummary> traces(@RequestParam(required = false) Instant from,
                                     @RequestParam(required = false) Instant to,
                                     @RequestParam(required = false) String name,
                                     @RequestParam(required = false) Integer limit) {
        TelemetryRequests.window(from, to, TelemetryRequests.MAX_TRACES_WINDOW);
        return queries.traces(from, to, TelemetryRequests.spanName(name), TelemetryRequests.limit(limit));
    }

    @Operation(summary = "Span tree of one trace", description = "For the trace waterfall view.")
    @GetMapping("/traces/{traceId}")
    public TraceView trace(@PathVariable String traceId) {
        return queries.trace(TelemetryRequests.traceId(traceId));
    }

    @Operation(summary = "Flow map for a window",
               description = "Nodes are instances, topics and lake tables. instance→topic edges carry the write rate. The window is at most 24 hours, otherwise 400.")
    @GetMapping("/flow")
    public FlowGraph flow(@RequestParam(required = false) Instant from, @RequestParam(required = false) Instant to) {
        TelemetryRequests.window(from, to, TelemetryRequests.MAX_FLOW_WINDOW);
        return queries.flow(from, to);
    }

    @Operation(summary = "Live edge of up to 32 metric series over one connection (SSE)",
               description = "event: bucket {series,t,value,min,max} for new or changed trailing buckets, where series is "
                       + "the request value verbatim; event: unavailable / available are connection-wide. Refetch gaps "
                       + "with /metrics/series on reconnect.")
    @Parameter(name = "series", in = ParameterIn.QUERY, required = true,
               description = "Repeat once per series (1–32): <name>|<tags>|<step>[|<agg>], agg = sum, avg (default) or max, gauges only; e.g. joxette.messages.written|topic=orders|10 "
                       + "or joxette.consumer.lag||10|sum. URL-encode the value.",
               array = @ArraySchema(schema = @Schema(type = "string")))
    @GetMapping(value = "/metrics/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter metricsStream(HttpServletRequest request) {
        // getParameterValues, not a List<String> binding: Spring would split a single value on its commas
        Map<String, LiveKey.Series> keys = SeriesStreamRequest.parse(request.getParameterValues("series"));
        SseEmitter emitter = new SseEmitter(0L);
        SseEventWriter writer = telemetryWriter(emitter);
        MultiplexedStream stream = new MultiplexedStream(MultiplexedStream.sse(writer), json, System::nanoTime);
        LiveSubscription all;
        try {
            all = stream.subscribeAll(hub, keys);
        } catch (RuntimeException e) {
            writer.close();
            throw e;
        }
        emitter.onCompletion(() -> { all.close(); writer.close(); });
        emitter.onTimeout(() -> { all.close(); writer.close(); });
        emitter.onError(t -> { all.close(); writer.close(); });
        return emitter;
    }

    @Operation(summary = "Live flow map, last minute (SSE)",
               description = "event: flow with a FlowGraph whenever it changes; event: unavailable / available.")
    @GetMapping(value = "/flow/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter flowStream() {
        return subscribe(LiveKey.FLOW);
    }

    private SseEventWriter telemetryWriter(SseEmitter emitter) {
        return new SseEventWriter(emitter, tasks, "telemetry-sse-writer",
                () -> UpstreamUnavailableException.telemetry("live streams are shutting down", null));
    }

    private SseEmitter subscribe(LiveKey key) {
        SseEmitter emitter = new SseEmitter(0L);
        SseEventWriter writer = telemetryWriter(emitter);
        LiveSubscription subscription;
        try {
            subscription = hub.subscribe(key, new SseLiveSubscriber(writer, json));
        } catch (RuntimeException e) {
            writer.close();
            throw e;
        }
        emitter.onCompletion(() -> { subscription.close(); writer.close(); });
        emitter.onTimeout(() -> { subscription.close(); writer.close(); });
        emitter.onError(t -> { subscription.close(); writer.close(); });
        return emitter;
    }
}
