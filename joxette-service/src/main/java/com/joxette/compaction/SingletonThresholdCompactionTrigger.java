package com.joxette.compaction;

import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.AskPattern;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Sends threshold runs to {@link CompactionSingletonActor}, the same path the cron and
 * {@code POST /compaction/trigger} use: while any run is in progress the singleton answers
 * {@link CompactionSingletonActor.CompactionBusy}, so a threshold run never overlaps the cron run.
 * Per-table {@code compaction_locks} still guard against other processes.
 */
@Component
public class SingletonThresholdCompactionTrigger implements ThresholdCompactionTrigger {

    private static final Duration ASK_TIMEOUT = Duration.ofSeconds(10);

    private final ActorRef<CompactionSingletonActor.CompactionCommand> compactionSingleton;
    private final ActorSystem<?> system;

    public SingletonThresholdCompactionTrigger(
            ActorRef<CompactionSingletonActor.CompactionCommand> compactionSingleton,
            ActorSystem<?> system) {
        this.compactionSingleton = compactionSingleton;
        this.system = system;
    }

    @Override
    public Outcome trigger(List<String> targets) {
        CompactionSingletonActor.TriggerReply reply = AskPattern.<CompactionSingletonActor.CompactionCommand, CompactionSingletonActor.TriggerReply>ask(
                compactionSingleton,
                replyTo -> new CompactionSingletonActor.TriggerCompaction(List.copyOf(targets), TriggerSource.THRESHOLD, replyTo),
                ASK_TIMEOUT,
                system.scheduler()
        ).toCompletableFuture().join();
        return reply instanceof CompactionSingletonActor.CompactionAccepted ? Outcome.ACCEPTED : Outcome.BUSY;
    }
}
