package com.joxette.replay;

import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.AskPattern;
import org.springframework.beans.factory.annotation.Qualifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.Executor;

/**
 * Starts a replay-to-topic through {@link ReplayCoordinatorActor} and streams its
 * {@link ReplayProgress} as SSE. A client disconnect (emitter completion, error or timeout)
 * sends {@code CancelReplay}, which interrupts the replay's virtual thread. Work that throws
 * ends the stream with a terminal {@code event: error} frame (the ProblemDetail payload of
 * {@link SseReplayHandler#problemPayload}, see docs/error-handling.md) and the replay is
 * recorded as failed.
 */
@Component
public class ReplaySseLauncher {

    private static final Logger log = LoggerFactory.getLogger(ReplaySseLauncher.class);

    private final ActorRef<ReplayCoordinatorActor.Cmd> replayCoordinator;
    private final ActorSystem<Void> actorSystem;
    private final Executor vtExecutor;

    public ReplaySseLauncher(ActorRef<ReplayCoordinatorActor.Cmd> replayCoordinator,
                             ActorSystem<Void> actorSystem,
                             @Qualifier("pekkoVtExecutor") Executor vtExecutor) {
        this.replayCoordinator = replayCoordinator;
        this.actorSystem = actorSystem;
        this.vtExecutor = vtExecutor;
    }

    /** Work that is also handed a heartbeat: it writes an SSE comment and throws once the client is gone. */
    @FunctionalInterface
    public interface HeartbeatWork {
        void run(Runnable heartbeat, java.util.function.Consumer<ReplayProgress> progressSink) throws Exception;
    }

    /** Starts {@code work}; each progress event is sent as SSE data, and the stream completes after it returns. */
    public SseEmitter start(String sourceTopic, String targetTopic, ReplayCoordinatorActor.ReplayWork work) {
        return startWithHeartbeat(sourceTopic, targetTopic, (heartbeat, progress) -> work.run(progress));
    }

    /**
     * Like {@link #start}, but {@code work} also gets a heartbeat that writes an SSE comment line
     * ({@code :heartbeat}); it throws {@link UncheckedIOException} when the write fails, so a paced
     * replay that calls it while it waits notices a gone client without sending anything.
     */
    public SseEmitter startWithHeartbeat(String sourceTopic, String targetTopic, HeartbeatWork work) {
        SseEmitter emitter = new SseEmitter(0L);
        Runnable heartbeat = () -> {
            try {
                emitter.send(SseEmitter.event().comment("heartbeat"));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        };

        // Ask the coordinator to start; it assigns the id and replies.
        String replayId = AskPattern.<ReplayCoordinatorActor.Cmd, String>ask(
                replayCoordinator,
                replyTo -> new ReplayCoordinatorActor.StartReplay(
                        sourceTopic, targetTopic, null,
                        // Wrap the work so progress also feeds the SSE emitter
                        progressSink -> {
                            try {
                                work.run(heartbeat, p -> {
                                    progressSink.accept(p);
                                    try {
                                        emitter.send(SseEmitter.event().data(p).build());
                                    } catch (IOException e) {
                                        throw new UncheckedIOException(e);
                                    }
                                });
                            } catch (Exception e) {
                                sendError(emitter, e);
                                throw e;
                            }
                            emitter.complete();
                        },
                        vtExecutor, replyTo),
                ReplayCoordinatorActor.ASK_TIMEOUT,
                actorSystem.scheduler()
        ).toCompletableFuture().join();

        // Client disconnect → cancel the VT via the coordinator
        Runnable cancel = () -> replayCoordinator.tell(new ReplayCoordinatorActor.CancelReplay(replayId));
        emitter.onCompletion(cancel);
        emitter.onError(t -> cancel.run());
        emitter.onTimeout(cancel);

        return emitter;
    }

    /** Best effort: the client may be gone (then the write fails and only the completion remains). */
    private void sendError(SseEmitter emitter, Exception cause) {
        if (!(cause instanceof UncheckedIOException) && !Thread.currentThread().isInterrupted()) {
            log.warn("Replay to topic failed", cause);
            try {
                emitter.send(SseEmitter.event().name("error").data(SseReplayHandler.problemPayload(cause), MediaType.APPLICATION_JSON));
            } catch (Exception ignored) {
                // client gone
            }
        }
        try {
            emitter.complete();
        } catch (Exception ignored) {
            // already completed
        }
    }
}
