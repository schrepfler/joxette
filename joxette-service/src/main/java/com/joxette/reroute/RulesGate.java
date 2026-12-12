package com.joxette.reroute;

import com.joxette.recording.InFlightBatches;
import com.joxette.replay.MessageRouter;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Waits until this node routes under the pinned rules: its router reached the pinned generation (a lower bound) and no
 * batch routed under an older generation is still in flight for the topic.
 */
@Component
public class RulesGate {

    private static final long POLL_MILLIS = 200;

    private final MessageRouter router;
    private final InFlightBatches inFlight;

    public RulesGate(MessageRouter router, InFlightBatches inFlight) {
        this.router = router;
        this.inFlight = inFlight;
    }

    /** @throws RerouteFailure {@code config-not-applied} when {@code timeout} passes first or the thread is interrupted */
    public void awaitApplied(PinnedRules pinned, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            if (router.generation() >= pinned.generation() && inFlight.noneOlderThan(pinned.topic(), pinned.generation())) {
                return;
            }
            long left = deadline - System.nanoTime();
            if (left <= 0) throw new RerouteFailure("config-not-applied");
            try {
                Thread.sleep(Math.min(POLL_MILLIS, Math.max(1, Duration.ofNanos(left).toMillis())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RerouteFailure("config-not-applied", "interrupted while waiting for the config", e);
            }
        }
    }
}
