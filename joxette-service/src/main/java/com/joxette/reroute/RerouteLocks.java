package com.joxette.reroute;

import com.joxette.compaction.CompactionLockManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * A chunk's compaction locks (spec 11.5 step 2): {@code entity:<type>} of the routed types sorted by name, then the
 * general table's target. Taken all or nothing through {@link CompactionLockManager#tryAcquireExclusive}, so a busy
 * lock leaves none held.
 */
final class RerouteLocks {

    private static final Logger log = LoggerFactory.getLogger(RerouteLocks.class);

    private final CompactionLockManager locks;
    private final List<String> targets;

    RerouteLocks(CompactionLockManager locks, List<String> targets) {
        this.locks = locks;
        this.targets = List.copyOf(targets);
    }

    List<String> targets() {
        return targets;
    }

    /** All of {@link #targets()} in order, or none (and false) when one is busy. */
    boolean tryAcquireAll() throws SQLException {
        List<String> held = new ArrayList<>();
        boolean ok = false;
        try {
            for (String t : targets) {
                if (!locks.tryAcquireExclusive(t)) return false;
                held.add(t);
            }
            ok = true;
            return true;
        } finally {
            if (!ok) release(held);
        }
    }

    void releaseAll() {
        release(targets);
    }

    /**
     * Releases the locks once {@code ended} completes (an apply still running, spec 11.5 "Lock lifetime"), on a virtual
     * thread of its own rather than the drain thread that completes it.
     */
    void releaseWhen(CompletableFuture<?> ended) {
        ended.whenCompleteAsync((r, e) -> {
            log.warn("Re-route: a chunk apply ended after the job stopped waiting for it; releasing its locks {}", targets);
            releaseAll();
        }, command -> Thread.ofVirtual().name("reroute-release-locks").start(command));
    }

    private void release(List<String> held) {
        for (int i = held.size() - 1; i >= 0; i--) locks.releaseExclusive(held.get(i));
    }
}
