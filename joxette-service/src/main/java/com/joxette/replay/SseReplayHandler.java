package com.joxette.replay;

import com.softwaremill.jox.flows.Flow;
import com.softwaremill.jox.flows.FlowEmit;
import com.softwaremill.jox.flows.Flows;
import com.softwaremill.jox.json.JsonFlow;
import com.softwaremill.jox.structured.Scopes;
import tools.jackson.databind.ObjectMapper;
import com.joxette.api.error.ErrorCodes;
import com.joxette.api.error.ErrorTypes;
import com.joxette.api.error.JoxetteException;
import com.joxette.api.error.StreamInterruptedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import org.springframework.context.SmartLifecycle;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Handles SSE ({@code text/event-stream}) and NDJSON
 * ({@code application/x-ndjson}) streaming for cassette replay endpoints.
 *
 * <p>Both formats share the same {@link RecordStreamer} abstraction: callers
 * provide a lambda that feeds records to a {@link Consumer} sink; this class
 * wraps the sink with format-specific serialisation.
 *
 * <h2>Error semantics</h2>
 *
 * <p>Errors raised <em>before</em> streaming begins (invalid query params,
 * malformed cursors, unknown resources) are thrown by the controller and
 * rendered as {@code application/problem+json} (RFC 7807) by
 * {@link com.joxette.api.error.GlobalExceptionHandler}. Streaming-format
 * handlers here are only invoked after pre-stream validation has succeeded.
 *
 * <p>Errors that surface <em>mid-stream</em> (e.g. DuckLake query failure
 * after records have already been written) cannot change the HTTP status —
 * the response has been committed. To give clients a structured, machine-
 * readable signal, this handler emits a terminal frame that mirrors the
 * ProblemDetail fields emitted by the global exception handler:
 *
 * <dl>
 *   <dt>SSE</dt>
 *   <dd>A final event of the form
 *       {@code event: error\ndata: {"type":"…","title":"…","status":500,"detail":"…","errorCode":"…"}\n\n}
 *       followed by {@code emitter.complete()}.</dd>
 *   <dt>NDJSON</dt>
 *   <dd>A final line of the form
 *       {@code {"_error":{"type":"…","title":"…","status":500,"detail":"…","errorCode":"…"}}}
 *       followed by a normal end-of-stream.</dd>
 * </dl>
 *
 * <p>Clients distinguish a normal end-of-stream from an error termination by
 * the presence of the {@code error} SSE event or the {@code _error} NDJSON
 * key. The underlying exception is always logged at {@code ERROR} level with
 * the full stack trace.
 */
@Component
public class SseReplayHandler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SseReplayHandler.class);

    // Tracks all VTs currently running a streaming replay so we can interrupt them on shutdown.
    private final Set<Thread> activeThreads = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;

    /**
     * Checked streaming callback: implementations call {@code sink.accept(record)}
     * for each record and may throw {@link SQLException}.
     */
    @FunctionalInterface
    public interface RecordStreamer<T> {
        void stream(Consumer<T> sink) throws SQLException;
    }

    private final ObjectMapper objectMapper;

    public SseReplayHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Creates a {@link SseEmitter} that asynchronously streams records as SSE
     * events on a virtual thread. Each record is serialised as a JSON data line.
     */
    public <T> SseEmitter streamSse(RecordStreamer<T> streamer) {
        return streamSse(null, null, streamer);
    }

    /**
     * Creates a {@link SseEmitter} that first emits a named preamble event (when
     * {@code preambleEventName} is non-null), then streams all data records.
     *
     * <p>Used to emit a {@code transform} event at stream start when a user pipeline
     * is active, so clients can detect that records have been processed.
     *
     * @param preambleEventName SSE event name for the preamble (e.g. {@code "transform"}),
     *                          or {@code null} to skip the preamble
     * @param preambleData      pre-serialised JSON string for the preamble data field;
     *                          ignored when {@code preambleEventName} is null
     * @param streamer          record source
     */
    public <T> SseEmitter streamSse(
            String preambleEventName, String preambleData, RecordStreamer<T> streamer) {
        SseEmitter emitter = new SseEmitter(0L); // no timeout
        Thread vt = Thread.ofVirtual().unstarted(
                () -> runTracked(emitter, () -> runStreamSse(emitter, preambleEventName, preambleData, streamer)));
        vt.start();
        return emitter;
    }

    /**
     * Shared body for {@link #streamSse}. Exposed package-private so tests can run the
     * streaming loop synchronously against a captured emitter without having to wait
     * for a virtual thread to finish.
     */
    <T> void runStreamSse(SseEmitter emitter, String preambleEventName, String preambleData,
                          RecordStreamer<T> streamer) {
        try {
            if (preambleEventName != null && preambleData != null) {
                emitter.send(SseEmitter.event()
                        .name(preambleEventName)
                        .data(preambleData)
                        .build());
            }
            streamer.stream(record -> {
                try {
                    emitter.send(SseEmitter.event()
                            .data(objectMapper.writeValueAsString(record))
                            .build());
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
            emitter.complete();
        } catch (java.io.UncheckedIOException e) {
            if (isClientDisconnect(e.getCause())) {
                log.debug("SSE client disconnected mid-stream: {}", e.getCause().getMessage());
                try { emitter.complete(); } catch (Exception ignored) {}
            } else {
                sendSseError(emitter, e.getCause());
            }
        } catch (IllegalStateException e) {
            // Emitter already completed (e.g. broken-pipe callback raced us) — nothing to do.
            log.debug("SSE emitter already completed: {}", e.getMessage());
        } catch (Exception e) {
            sendSseError(emitter, e);
        }
    }

    /**
     * Returns a {@link StreamingResponseBody} that writes records as newline-
     * delimited JSON. Each line is flushed immediately so clients receive
     * incremental output.
     */
    public <T> StreamingResponseBody streamNdjson(RecordStreamer<T> streamer) {
        return streamNdjson(null, streamer);
    }

    /**
     * Returns a {@link StreamingResponseBody} that first writes a preamble line
     * (when non-null), then streams all data records as newline-delimited JSON.
     *
     * <p>Used to emit a {@code {"event":"transform",...}} line at stream start when
     * a user pipeline is active.
     *
     * @param preambleLine pre-serialised JSON string to write as the first line,
     *                     or {@code null} to skip
     * @param streamer     record source
     */
    public <T> StreamingResponseBody streamNdjson(String preambleLine, RecordStreamer<T> streamer) {
        return rawOutputStream -> {
            NdjsonTermination termination = new NdjsonTermination(rawOutputStream);
            LineTrackingOutputStream outputStream = termination.out;
            // preambleLine arrives pre-serialised (built by the caller via
            // objectMapper.writeValueAsString already) -- write it directly rather
            // than round-tripping it back through Jackson.
            if (preambleLine != null) {
                outputStream.write(preambleLine.getBytes(StandardCharsets.UTF_8));
                outputStream.write('\n');
                outputStream.flush();
            }
            try {
                Scopes.<Void>supervised(scope -> {
                    Flow<NdjsonLine> flow = Flows.usingEmit(emit -> {
                        try {
                            streamer.stream(record -> {
                                termination.checkCancelled();
                                try {
                                    emit.apply(new NdjsonLine.RecordLine<>(record));
                                } catch (Exception e) {
                                    if (e instanceof InterruptedException) Thread.currentThread().interrupt();
                                    throw new RuntimeException(e);
                                }
                            });
                        } catch (SQLException | RuntimeException e) {
                            termination.emitErrorFrame(emit, e);
                        }
                    });
                    renderAndWrite(outputStream, flow);
                    return null;
                });
            } catch (InterruptedException e) {
                // Interrupted from outside, e.g. Spring cancelling the task on timeout.
                termination.endAbnormally(e);
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                // The error frame itself failed to reach the client (e.g. broken pipe
                // surfaced only once we tried to write it) or the Flow machinery hit
                // an unexpected failure.
                log.debug("NDJSON stream terminated abnormally: {}", e.getMessage());
                termination.endAbnormally(e);
            }
        };
    }

    /**
     * SSE streaming variant for {@code follow=true} replays.
     *
     * <p>Invokes {@code streamer} with a sink and a {@link FollowHooks}; the
     * streamer first drains history through the sink, then (via the hooks)
     * emits a {@code follow} preamble event, then enters the live tail loop.
     * During the live loop, idle periods emit a {@code :heartbeat} SSE comment
     * every {@code heartbeat} so intermediaries keep the connection open.
     *
     * <p>On emitter completion / error / timeout the follow subscription is
     * closed via {@code onClose}, mirroring the cancellation pattern used by
     * {@link #streamSseScheduled}.
     *
     * @param heartbeat       heartbeat cadence (SSE comments while idle)
     * @param onClose         called exactly once when the emitter completes,
     *                        errors, or times out — typically
     *                        {@code FollowSubscription::close}
     * @param streamer        invoked with sink + hooks on a virtual thread
     */
    public <T> SseEmitter streamSseFollow(
            Duration heartbeat,
            Runnable onClose,
            FollowRecordStreamer<T> streamer) {
        SseEmitter emitter = new SseEmitter(0L);
        java.util.concurrent.atomic.AtomicBoolean cleanedUp =
                new java.util.concurrent.atomic.AtomicBoolean();
        Runnable cleanup = () -> {
            if (cleanedUp.compareAndSet(false, true)) {
                try { onClose.run(); } catch (Exception ignored) {}
            }
        };
        emitter.onCompletion(cleanup);
        emitter.onError(t -> cleanup.run());
        emitter.onTimeout(cleanup);

        Thread vt = Thread.ofVirtual().unstarted(() -> runTracked(emitter, () -> {
            try {
                FollowHooks<T> hooks = new FollowHooks<>() {
                    @Override public Duration heartbeatInterval() { return heartbeat; }
                    @Override public void onHistoricalEnd() {
                        try {
                            emitter.send(SseEmitter.event()
                                    .name("follow")
                                    .data("{}")
                                    .build());
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    }
                    @Override public void onHeartbeat() {
                        try {
                            emitter.send(SseEmitter.event().comment("heartbeat").build());
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    }
                    @Override public void onOverflow() {
                        try {
                            emitter.send(SseEmitter.event()
                                    .name("overflow")
                                    .data("{\"reason\":\"buffer overflow\"}")
                                    .build());
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    }
                };
                streamer.stream(record -> {
                    try {
                        emitter.send(SseEmitter.event()
                                .data(objectMapper.writeValueAsString(record))
                                .build());
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                }, hooks);
                emitter.complete();
            } catch (java.io.UncheckedIOException e) {
                if (isClientDisconnect(e.getCause())) {
                    log.debug("SSE follow client disconnected mid-stream: {}", e.getCause().getMessage());
                    try { emitter.complete(); } catch (Exception ignored) {}
                } else {
                    sendSseError(emitter, e.getCause());
                }
            } catch (IllegalStateException e) {
                log.debug("SSE follow emitter already completed: {}", e.getMessage());
            } catch (Exception e) {
                sendSseError(emitter, e);
            } finally {
                cleanup.run();
            }
        }));
        vt.start();
        return emitter;
    }

    /**
     * NDJSON streaming variant for {@code follow=true} replays.
     *
     * <p>First streams history as NDJSON lines, then (via hooks) writes a
     * {@code {"event":"follow"}} preamble line and enters the live tail loop.
     * Idle periods emit a {@code {"event":"heartbeat","ts":"..."}} line every
     * {@code heartbeat}.  On overflow a terminal
     * {@code {"event":"overflow",...}} line is written and the stream ends.
     */
    public <T> StreamingResponseBody streamNdjsonFollow(
            Duration heartbeat,
            Runnable onClose,
            FollowRecordStreamer<T> streamer) {
        return rawOutputStream -> {
            NdjsonTermination termination = new NdjsonTermination(rawOutputStream);
            LineTrackingOutputStream outputStream = termination.out;
            java.util.concurrent.atomic.AtomicBoolean cleanedUp =
                    new java.util.concurrent.atomic.AtomicBoolean();
            Runnable cleanup = () -> {
                if (cleanedUp.compareAndSet(false, true)) {
                    try { onClose.run(); } catch (Exception ignored) {}
                }
            };
            try {
                try {
                    Scopes.<Void>supervised(scope -> {
                        Flow<NdjsonLine> flow = Flows.usingEmit(emit -> {
                            FollowHooks<T> hooks = new FollowHooks<>() {
                                @Override public Duration heartbeatInterval() { return heartbeat; }
                                @Override public void onHistoricalEnd() {
                                    try {
                                        emit.apply(new NdjsonLine.ControlEvent(orderedMap("event", "follow")));
                                    } catch (Exception e) { throw new RuntimeException(e); }
                                }
                                @Override public void onHeartbeat() {
                                    termination.checkCancelled();
                                    try {
                                        emit.apply(new NdjsonLine.ControlEvent(orderedMap(
                                                "event", "heartbeat", "ts", Instant.now().toString())));
                                    } catch (Exception e) { throw new RuntimeException(e); }
                                }
                                @Override public void onOverflow() {
                                    try {
                                        emit.apply(new NdjsonLine.ControlEvent(orderedMap(
                                                "event", "overflow", "reason", "buffer overflow")));
                                    } catch (Exception e) { throw new RuntimeException(e); }
                                }
                            };
                            try {
                                streamer.stream(record -> {
                                    termination.checkCancelled();
                                    try {
                                        emit.apply(new NdjsonLine.RecordLine<>(record));
                                    } catch (Exception e) {
                                        if (e instanceof InterruptedException) Thread.currentThread().interrupt();
                                        throw new RuntimeException(e);
                                    }
                                }, hooks);
                            } catch (SQLException | RuntimeException e) {
                                termination.emitErrorFrame(emit, e);
                            }
                        });
                        renderAndWrite(outputStream, flow);
                        return null;
                    });
                } catch (InterruptedException e) {
                    termination.endAbnormally(e);
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    log.debug("NDJSON follow stream terminated abnormally: {}", e.getMessage());
                    termination.endAbnormally(e);
                }
            } finally {
                cleanup.run();
            }
        };
    }

    /**
     * Builds a key-ordered map for {@link NdjsonLine.ControlEvent} payloads.
     * {@code Map.of(...)} does not preserve insertion order, which would make
     * multi-key control lines render with a nondeterministic key order; this
     * guarantees the same order every time, matching the hand-built JSON
     * strings this migration replaces.
     */
    private static Map<String, Object> orderedMap(Object... keysAndValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }

    /**
     * Renders {@code flow} as NDJSON and writes each resulting chunk directly to
     * {@code outputStream}, flushing after every chunk. Deliberately not
     * {@code ByteFlow.runToOutputStream} — that closes the stream on any exception
     * (which would fire before an error already emitted into the flow gets written)
     * and never flushes between chunks (which would delay live/follow-mode output).
     */
    private void renderAndWrite(java.io.OutputStream outputStream, Flow<NdjsonLine> flow) throws Exception {
        JsonFlow.renderNdjson(flow, objectMapper.writerFor(NdjsonLine.class))
                .runForeach(chunk -> {
                    outputStream.write(chunk.toArray());
                    outputStream.flush();
                });
    }

    /**
     * Streamer signature for follow-mode replays: the replay service is invoked
     * with both a record sink and a {@link FollowHooks} callback surface so it
     * can signal historical-end, heartbeat, and overflow transitions.
     */
    @FunctionalInterface
    public interface FollowRecordStreamer<T> {
        void stream(Consumer<T> sink, FollowHooks<T> hooks) throws SQLException;
    }

    /**
     * Creates a {@link SseEmitter} for a scheduled replay.
     *
     * <p>Immediately sends a {@code scheduled} SSE event with the resolved start time,
     * then blocks until {@code scheduledAt} is reached (or until the replay is cancelled).
     * Once the start time arrives, records are streamed as normal SSE data events.
     * If the replay is cancelled while waiting, a {@code cancelled} event is sent.
     *
     * <p>If the SSE client disconnects before streaming begins,
     * {@link ScheduledReplayService#cancelIfPending(String)} is called automatically.
     */
    public <T> SseEmitter streamSseScheduled(
            String id,
            Instant scheduledAt,
            ScheduledReplayService schedService,
            RecordStreamer<T> streamer) {
        SseEmitter emitter = new SseEmitter(0L);
        emitter.onError(t -> schedService.cancelIfPending(id));
        Thread vt = Thread.ofVirtual().unstarted(() -> runTracked(emitter, () -> {
            try {
                String scheduledJson = objectMapper.writeValueAsString(
                        Map.of("id", id, "scheduledAt", scheduledAt.toString()));
                emitter.send(SseEmitter.event().name("scheduled").data(scheduledJson).build());

                long delayMs = Math.max(0L, scheduledAt.toEpochMilli() - Instant.now().toEpochMilli());
                boolean proceed = schedService.awaitStart(id, delayMs);
                if (!proceed) {
                    try {
                        emitter.send(SseEmitter.event().name("cancelled")
                                .data("{\"id\":\"" + id + "\"}").build());
                    } catch (Exception ignored) { /* client may have disconnected */ }
                    try { emitter.complete(); } catch (Exception ignored) {}
                    return;
                }

                schedService.markStreaming(id);
                streamer.stream(record -> {
                    try {
                        emitter.send(SseEmitter.event()
                                .data(objectMapper.writeValueAsString(record))
                                .build());
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                });
                schedService.markCompleted(id);
                emitter.complete();
            } catch (java.io.UncheckedIOException e) {
                schedService.markFailed(id);
                sendSseError(emitter, e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                schedService.markFailed(id);
                sendSseError(emitter, e);
            } catch (Exception e) {
                schedService.markFailed(id);
                sendSseError(emitter, e);
            }
        }));
        vt.start();
        return emitter;
    }

    /**
     * Returns a {@link StreamingResponseBody} for a scheduled replay.
     *
     * <p>Immediately writes a {@code scheduled} NDJSON line with the resolved start time,
     * then blocks until {@code scheduledAt} is reached (or until cancelled).
     * Once the start time arrives, records are streamed as normal NDJSON lines.
     * If cancelled while waiting, a {@code cancelled} NDJSON line is written and the stream ends.
     */
    public <T> StreamingResponseBody streamNdjsonScheduled(
            String id,
            Instant scheduledAt,
            ScheduledReplayService schedService,
            RecordStreamer<T> streamer) {
        return rawOutputStream -> {
            NdjsonTermination termination = new NdjsonTermination(rawOutputStream);
            LineTrackingOutputStream outputStream = termination.out;
            try {
                Scopes.<Void>supervised(scope -> {
                    Flow<NdjsonLine> flow = Flows.usingEmit(emit -> {
                        emit.apply(new NdjsonLine.ControlEvent(orderedMap(
                                "event", "scheduled", "id", id, "scheduledAt", scheduledAt.toString())));

                        long delayMs = Math.max(0L, scheduledAt.toEpochMilli() - Instant.now().toEpochMilli());
                        boolean proceed;
                        try {
                            proceed = schedService.awaitStart(id, delayMs);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            schedService.markFailed(id);
                            termination.emitErrorFrame(emit, e);
                            return;
                        }
                        if (!proceed) {
                            emit.apply(new NdjsonLine.ControlEvent(orderedMap("event", "cancelled", "id", id)));
                            return;
                        }

                        schedService.markStreaming(id);
                        try {
                            streamer.stream(record -> {
                                termination.checkCancelled();
                                try {
                                    emit.apply(new NdjsonLine.RecordLine<>(record));
                                } catch (Exception e) {
                                    if (e instanceof InterruptedException) Thread.currentThread().interrupt();
                                    throw new RuntimeException(e);
                                }
                            });
                            schedService.markCompleted(id);
                        } catch (SQLException | RuntimeException e) {
                            schedService.markFailed(id);
                            termination.emitErrorFrame(emit, e);
                        }
                    });
                    renderAndWrite(outputStream, flow);
                    return null;
                });
            } catch (InterruptedException e) {
                termination.endAbnormally(e);
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.debug("NDJSON scheduled stream terminated abnormally: {}", e.getMessage());
                termination.endAbnormally(e);
            }
        };
    }

    // =========================================================================
    // Shutdown lifecycle — interrupts in-flight VTs before Tomcat closes
    // =========================================================================

    /**
     * Registers the current thread, runs {@code body}, then deregisters.
     * If the thread is interrupted while running (e.g. during shutdown) the
     * emitter is completed so the HTTP response is closed before Tomcat times out.
     */
    private void runTracked(SseEmitter emitter, Runnable body) {
        activeThreads.add(Thread.currentThread());
        try {
            body.run();
        } finally {
            activeThreads.remove(Thread.currentThread());
            // Ensure the emitter is closed so Tomcat sees the request finish.
            if (Thread.currentThread().isInterrupted()) {
                try { emitter.complete(); } catch (Exception ignored) {}
            }
        }
    }

    /** Package-private for tests: number of VTs currently tracked in-flight. */
    int activeThreadCount() {
        return activeThreads.size();
    }

    /**
     * Phase must be higher than Tomcat's graceful-shutdown phase so this runs first
     * and all replay VTs have released their HTTP connections before Tomcat starts its
     * 30 s drain clock.  Spring registers {@code webServerGracefulShutdown} at
     * {@code MAX_VALUE - 1024}; we therefore use {@code MAX_VALUE - 512}.
     */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 512;
    }

    @Override
    public boolean isAutoStartup() { return true; }

    @Override
    public void start() { running = true; }

    @Override
    public boolean isRunning() { return running; }

    /**
     * Interrupts all active replay VTs and marks this bean stopped so Spring
     * does not call {@link #stop()} a second time.
     */
    @Override
    public void stop() {
        running = false;
        int count = activeThreads.size();
        if (count > 0) {
            log.info("SseReplayHandler: interrupting {} in-flight replay VT(s) for shutdown", count);
            for (Thread t : activeThreads) {
                t.interrupt();
            }
        }
    }

    // =========================================================================
    // Mid-stream error helpers — see class-level Javadoc for the contract.
    // =========================================================================

    /**
     * Maps any throwable to the RFC 7807 ProblemDetail fields shared with
     * {@link com.joxette.api.error.GlobalExceptionHandler}. {@link JoxetteException}
     * instances surface their typed status/type/title/errorCode; everything else
     * is reported as a 500 Internal Server Error with a generic message so we
     * don't leak stack traces or driver internals to clients.
     */
    static Map<String, Object> problemPayload(Throwable t) {
        if (!(t instanceof JoxetteException) && isInterruption(t)) {
            t = StreamInterruptedException.interrupted();
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        if (t instanceof JoxetteException je) {
            payload.put("type", je.type().toString());
            payload.put("title", je.title());
            payload.put("status", je.status().value());
            payload.put("detail", je.detail());
            payload.put("errorCode", je.errorCode());
            payload.putAll(com.joxette.api.error.ProblemDetailSupport.extensions(je));
        } else {
            payload.put("type", ErrorTypes.INTERNAL.toString());
            payload.put("title", "Internal Server Error");
            payload.put("status", HttpStatus.INTERNAL_SERVER_ERROR.value());
            payload.put("detail", "Stream terminated abnormally. See server logs for details.");
            payload.put("errorCode", ErrorCodes.INTERNAL);
        }
        payload.put("timestamp", Instant.now().toString());
        return payload;
    }

    /**
     * Returns true when the exception represents a client-side disconnect:
     * broken pipe, reset by peer, or Spring's AsyncRequestNotUsableException.
     * These are not server errors and should not be logged at ERROR.
     */
    private static boolean isClientDisconnect(Throwable t) {
        if (t == null) return false;
        String name = t.getClass().getName();
        if (name.contains("AsyncRequestNotUsableException")) return true;
        String msg = t.getMessage();
        if (msg == null) return false;
        String lower = msg.toLowerCase();
        return lower.contains("broken pipe")
                || lower.contains("connection reset")
                || lower.contains("closed")
                || lower.contains("reset by peer");
    }

    /** True when {@code t} or a cause is a {@link ClientGoneException}. */
    private static boolean causedByClientGone(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof ClientGoneException) return true;
            if (c.getCause() == c) break;
        }
        return false;
    }

    /** {@link #isClientDisconnect} for {@code t} or any of its causes. */
    private static boolean causedByClientDisconnect(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof ClientGoneException || isClientDisconnect(c)) return true;
            if (c.getCause() == c) break;
        }
        return false;
    }

    /**
     * True when {@code t} (or a cause) is a thread interruption: the stream was cancelled
     * from outside (stream timeout, shutdown) rather than failing on its own.
     */
    static boolean isInterruption(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof InterruptedException
                    || c instanceof java.nio.channels.ClosedByInterruptException
                    || c instanceof StreamInterruptedException) {
                return true;
            }
            if (c.getCause() == c) break;
        }
        return false;
    }

    /** Thrown into a stream whose async request the container reported as failed. */
    private static final class ClientGoneException extends RuntimeException {
        ClientGoneException() {
            super("async request failed (client gone)", null, false, false);
        }
    }

    /**
     * How one NDJSON stream ends early: checks {@link StreamCancellation} between
     * records, and writes the terminal {@code _error} frame at most once, logging the
     * cause once.
     */
    private final class NdjsonTermination {
        final LineTrackingOutputStream out;
        private final StreamCancellation cancellation;
        private final AtomicBoolean frameWritten = new AtomicBoolean();
        private final AtomicBoolean reported = new AtomicBoolean();

        /** Must run on the streaming thread, where {@link StreamingResponseContext} is bound. */
        NdjsonTermination(java.io.OutputStream rawOutputStream) throws IOException {
            this.out = new LineTrackingOutputStream(StreamingResponseContext.flushingOutputStream(rawOutputStream));
            this.cancellation = StreamingResponseContext.cancellation();
        }

        /**
         * Stops the stream if it timed out, its request failed, or its thread was
         * interrupted. Called before every record and heartbeat: record sources rarely
         * block interruptibly, and an interrupt may already have been swallowed by a
         * write (see {@link StreamCancellation}).
         */
        void checkCancelled() {
            if (cancellation.containerError()) throw new ClientGoneException();
            if (cancellation.timedOut()) throw StreamInterruptedException.timeout();
            if (Thread.currentThread().isInterrupted()) throw StreamInterruptedException.interrupted();
        }

        /**
         * What the terminal frame reports for {@code e}, or {@code null} when the client
         * is gone (nobody would read it).
         */
        private Throwable frameCause(Throwable e) {
            // A client that is gone stays gone, deadline or not: no frame, no WARN. Checked
            // first: Spring interrupts the task before reporting the error, so the stream
            // may already have stopped with StreamInterruptedException.interrupted().
            if (cancellation.containerError() || causedByClientGone(e)) return null;
            if (e instanceof StreamInterruptedException) return e;
            boolean interrupted = isInterruption(e);
            boolean disconnect = causedByClientDisconnect(e);
            // After the container's timeout fired, Spring may already have completed the
            // response, so writes fail like a disconnect; that is still the timeout.
            if (cancellation.timedOut() && (interrupted || (disconnect && cancellation.timeoutFired()))) {
                return StreamInterruptedException.timeout();
            }
            if (disconnect) return null;
            if (interrupted) return StreamInterruptedException.interrupted();
            return e;
        }

        private void report(Throwable cause) {
            if (!reported.compareAndSet(false, true)) return;
            if (cause instanceof StreamInterruptedException sie) {
                log.warn("NDJSON stream ended early: {}", sie.detail());
            } else {
                logStreamFailure("Mid-stream NDJSON replay failure", cause);
            }
        }

        /** Mid-stream failure inside the flow: emits the terminal frame through it. */
        void emitErrorFrame(FlowEmit<NdjsonLine> emit, Throwable e) throws Exception {
            Throwable cause = frameCause(e);
            if (cause == null) {
                log.debug("NDJSON client disconnected mid-stream: {}", e.getMessage());
                return;
            }
            report(cause);
            // A pending interrupt must not abort the frame write; restore it afterwards.
            boolean interrupted = Thread.interrupted();
            try {
                emit.apply(new NdjsonLine.ErrorFrame(Map.of("_error", problemPayload(cause))));
                frameWritten.set(true);
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }

        /**
         * The stream ended abnormally outside the flow's own error handling (interrupted,
         * or the flow or the in-flow frame write failed). Writes the terminal frame
         * directly unless one was written or the client is gone; if the last line was
         * cut short, a newline goes first so the frame is a line of its own.
         */
        void endAbnormally(Throwable e) {
            if (frameWritten.get()) return;
            Throwable cause = frameCause(e);
            if (cause == null) {
                log.debug("NDJSON client disconnected, stream terminated: {}", e.getMessage());
                return;
            }
            report(cause);
            boolean interrupted = Thread.interrupted();
            try {
                if (!out.atLineStart()) {
                    out.write('\n');
                }
                out.write(objectMapper.writeValueAsBytes(Map.of("_error", problemPayload(cause))));
                out.write('\n');
                out.flush();
                frameWritten.set(true);
            } catch (Exception writeFailure) {
                log.debug("Could not write the terminal NDJSON error frame: {}", writeFailure.getMessage());
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }

    /** Remembers whether the last byte written ended a line. */
    static final class LineTrackingOutputStream extends java.io.FilterOutputStream {
        private boolean atLineStart = true;

        LineTrackingOutputStream(java.io.OutputStream out) {
            super(out);
        }

        boolean atLineStart() {
            return atLineStart;
        }

        @Override
        public void write(int b) throws IOException {
            atLineStart = false; // stays false if the write fails part-way
            out.write(b);
            atLineStart = b == '\n';
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (len == 0) return;
            atLineStart = false;
            out.write(b, off, len);
            atLineStart = b[off + len - 1] == '\n';
        }
    }

    /** Logs {@code cause} at ERROR, appending SQL error-code and SQLState when available. */
    private void logStreamFailure(String message, Throwable cause) {
        if (cause instanceof SQLException sqle) {
            log.error("{} [sqlErrorCode={}, sqlState={}]", message, sqle.getErrorCode(), sqle.getSQLState(), sqle);
        } else {
            log.error(message, cause);
        }
    }

    /**
     * Emits a terminal {@code event: error} SSE frame carrying a ProblemDetail-shaped
     * payload, then completes the emitter normally. The underlying cause is logged
     * at ERROR. Client-disconnect causes are demoted to DEBUG. Swallows any
     * {@link IOException} or {@link IllegalStateException} from the emitter
     * (the client may have already disconnected).
     */
    private void sendSseError(SseEmitter emitter, Throwable cause) {
        if (isClientDisconnect(cause)) {
            log.debug("SSE client disconnected, stream terminated: {}", cause.getMessage());
        } else {
            logStreamFailure("Mid-stream SSE replay failure", cause);
            try {
                String payload = objectMapper.writeValueAsString(problemPayload(cause));
                emitter.send(SseEmitter.event().name("error").data(payload).build());
            } catch (Exception ignored) {
                // Client may have disconnected; nothing we can do.
            }
        }
        try { emitter.complete(); } catch (Exception ignored) {}
    }
}
