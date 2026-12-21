package com.joxette.streams.replay;

import com.joxette.replay.EntityReplayService.SessionStart;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.function.Consumer;

/**
 * Lazily merges per-entity schedules into one time-ordered stream. A session is loaded only once
 * the stream reaches its start, so memory holds the live sessions plus one page of session starts.
 */
public final class ScheduledMerge implements Iterator<ScheduledMessage> {

    private record Item(ScheduledMessage msg, int index) {}

    private static final Comparator<Item> ORDER = Comparator
            .<Item, Duration>comparing(i -> i.msg().offset())
            .thenComparing(i -> i.msg().record().entityId())
            .thenComparingInt(Item::index);

    private final SessionSource src;
    private Instant windowStart;
    private final double speed;
    private final int pageSize;
    private final PriorityQueue<Item> heap = new PriorityQueue<>(ORDER);
    private final ArrayDeque<SessionStart> page = new ArrayDeque<>();
    private boolean exhausted;

    /**
     * @param windowStart the instant that maps to offset 0; null = the first session's start
     *                    (the earliest session start, since sources page in start order)
     */
    public ScheduledMerge(SessionSource src, Instant windowStart, double speed, int pageSize) {
        if (!Double.isFinite(speed) || speed <= 0) {
            throw new IllegalArgumentException("speed must be finite and > 0: " + speed);
        }
        if (pageSize < 1) {
            throw new IllegalArgumentException("pageSize must be >= 1: " + pageSize);
        }
        this.src = src;
        this.windowStart = windowStart;
        this.speed = speed;
        this.pageSize = pageSize;
    }

    private Duration startOffset(SessionStart s) {
        if (windowStart == null) {
            windowStart = s.firstTs();
        }
        Duration d = Duration.between(windowStart, s.firstTs());
        if (d.isNegative()) {
            return Duration.ZERO;
        }
        return Duration.ofNanos((long) (d.toNanos() / speed));
    }

    private SessionStart peekStart() {
        if (page.isEmpty() && !exhausted) {
            List<SessionStart> n = src.next(pageSize);
            if (n.isEmpty()) {
                exhausted = true;
            } else {
                page.addAll(n);
            }
        }
        return page.peek();
    }

    /** Loads sessions due before the heap's head; stops early once the thread is interrupted (a cancel). */
    private void fill() {
        while (true) {
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            SessionStart s = peekStart();
            if (s == null) {
                return;
            }
            Duration so = startOffset(s);
            if (!heap.isEmpty() && so.compareTo(heap.peek().msg().offset()) > 0) {
                return;
            }
            page.poll();
            List<ScheduledMessage> msgs = src.schedule(s, so);
            for (int i = 0; i < msgs.size(); i++) {
                heap.add(new Item(msgs.get(i), i));
            }
        }
    }

    @Override
    public boolean hasNext() {
        fill();
        return !heap.isEmpty();
    }

    @Override
    public ScheduledMessage next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        return heap.poll().msg();
    }

    /**
     * Sends each message at {@code start + offset}; an interrupt stops it and keeps the flag set.
     * The flag is checked before every send, since {@code sleepUntil} returns without looking at
     * it when the message is already due (a burst at high speed).
     */
    public static void emit(Iterator<ScheduledMessage> m, ReplayClock clock, Consumer<ScheduledMessage> send) {
        long start = clock.nanoTime();
        try {
            while (!Thread.currentThread().isInterrupted() && m.hasNext()) {
                ScheduledMessage msg = m.next();
                clock.sleepUntil(start + msg.offset().toNanos());
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
                send.accept(msg);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
