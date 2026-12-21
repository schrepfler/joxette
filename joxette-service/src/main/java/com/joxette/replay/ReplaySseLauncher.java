package com.joxette.replay;

import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.AskPattern;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.Executor;

/**
 * Starts a replay-to-topic through {@link ReplayCoordinatorActor} and streams its
 * {@link ReplayProgress} as SSE. A client disconnect (emitter completion, error or timeout)
 * sends {@code CancelReplay}, which interrupts the replay's virtual thread.
 */
@Component
public class ReplaySseLauncher {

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

    /** Starts {@code work}; each progress event is sent as SSE data, and the stream completes after it returns. */
    public SseEmitter start(String sourceTopic, String targetTopic, ReplayCoordinatorActor.ReplayWork work) {
        SseEmitter emitter = new SseEmitter(0L);

        // Ask the coordinator to start; it assigns the id and replies.
        String replayId = AskPattern.<ReplayCoordinatorActor.Cmd, String>ask(
                replayCoordinator,
                replyTo -> new ReplayCoordinatorActor.StartReplay(
                        sourceTopic, targetTopic, null,
                        // Wrap the work so progress also feeds the SSE emitter
                        progressSink -> {
                            work.run(p -> {
                                progressSink.accept(p);
                                try {
                                    emitter.send(SseEmitter.event().data(p).build());
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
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
}
