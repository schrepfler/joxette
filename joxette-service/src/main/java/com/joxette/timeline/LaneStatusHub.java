package com.joxette.timeline;

import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.TopicConfigChanged;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.Props;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Fans topic config events (cluster-wide, via {@link ConfigEventBus}) out to open follow
 * sessions, which turn {@code paused} / {@code resumed} / {@code deleted} into lane-status.
 * One adapter actor for the whole node.
 */
@Component
public class LaneStatusHub {

    private static final Logger log = LoggerFactory.getLogger(LaneStatusHub.class);

    private final ConfigEventBus bus;
    private final ActorSystem<Void> system;
    private final Set<Consumer<TopicConfigChanged>> listeners = ConcurrentHashMap.newKeySet();
    private volatile ActorRef<TopicConfigChanged> adapter;

    public LaneStatusHub(ConfigEventBus bus, ActorSystem<Void> system) {
        this.bus = bus;
        this.system = system;
    }

    @PostConstruct
    public void start() {
        if (system == null || bus == null) return;
        adapter = system.systemActorOf(
                Behaviors.receive(TopicConfigChanged.class)
                        .onAnyMessage(e -> {
                            dispatch(e);
                            return Behaviors.same();
                        })
                        .build(),
                "stream-lane-status-adapter", Props.empty());
        bus.subscribeToTopicConfig(adapter);
    }

    @PreDestroy
    public void stop() {
        ActorRef<TopicConfigChanged> a = adapter;
        if (a != null && bus != null) bus.unsubscribeFromTopicConfig(a);
    }

    public AutoCloseable register(Consumer<TopicConfigChanged> listener) {
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    void dispatch(TopicConfigChanged e) {
        for (Consumer<TopicConfigChanged> l : listeners) {
            try {
                l.accept(e);
            } catch (RuntimeException ex) {
                log.debug("lane-status listener failed for {}: {}", e, ex.getMessage());
            }
        }
    }
}
