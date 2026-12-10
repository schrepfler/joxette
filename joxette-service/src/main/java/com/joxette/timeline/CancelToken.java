package com.joxette.timeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/** Cancels a caller's queries from another thread (a newer preview of the same session, spec 7.2 Supersede). */
public final class CancelToken {

    private static final Logger log = LoggerFactory.getLogger(CancelToken.class);

    /** One registration; {@code fired} keeps a listener to one run when cancel() and onCancel() race. */
    private static final class Listener {
        final Runnable action;
        final AtomicBoolean fired = new AtomicBoolean();

        Listener(Runnable action) {
            this.action = action;
        }

        /** A failing listener is logged and never stops the others. */
        void fire() {
            if (!fired.compareAndSet(false, true)) return;
            try {
                action.run();
            } catch (RuntimeException e) {
                log.warn("cancel listener failed", e);
            }
        }
    }

    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final Set<Listener> listeners = ConcurrentHashMap.newKeySet();

    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            for (Listener l : listeners) l.fire();
        }
    }

    public boolean isCancelled() {
        return cancelled.get();
    }

    /** Runs {@code listener} once on cancel (at once when already cancelled); the returned action unregisters it. */
    public Runnable onCancel(Runnable listener) {
        Listener l = new Listener(listener);
        listeners.add(l);
        if (cancelled.get()) l.fire();
        return () -> listeners.remove(l);
    }
}
