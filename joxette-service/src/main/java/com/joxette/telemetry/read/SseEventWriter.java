package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Decouples hub pollers from a slow SSE client. {@link #offer} never blocks: it queues into a
 * bounded buffer that one writer virtual thread drains into {@link SseEmitter#send}. A client
 * that falls {@value #CAPACITY} events behind, or a failed write, closes the writer and
 * completes the emitter; later offers throw {@link IOException} so the hub drops the subscriber.
 */
public final class SseEventWriter {

    static final int CAPACITY = 256;

    private final SseEmitter emitter;
    private final BlockingQueue<SseEmitter.SseEventBuilder> queue = new ArrayBlockingQueue<>(CAPACITY);
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile Thread writer;
    private final BackgroundTaskRegistry.TaskHandle handle;

    public SseEventWriter(SseEmitter emitter, BackgroundTaskRegistry registry) {
        this.emitter = emitter;
        try {
            this.handle = registry.submit("telemetry-sse-writer", this::drain);
        } catch (IllegalStateException e) {
            // registry no longer accepts tasks: the node is shutting down -> typed 503, not 500
            throw UpstreamUnavailableException.telemetry("live streams are shutting down", null);
        }
    }

    /** Queues an event without blocking; throws once the writer is closed or when the buffer is full. */
    public void offer(SseEmitter.SseEventBuilder event) throws IOException {
        if (closed.get()) throw new IOException("SSE stream closed");
        if (!queue.offer(event)) {
            close();
            throw new IOException("SSE client too slow: " + CAPACITY + " events buffered");
        }
        // a concurrent close() may have cleared the queue just before our offer landed
        if (closed.get()) throw new IOException("SSE stream closed");
    }

    public void event(String name, String data) throws IOException {
        offer(SseEmitter.event().name(name).data(data, MediaType.APPLICATION_JSON));
    }

    public void comment(String text) throws IOException {
        offer(SseEmitter.event().comment(text));
    }

    /** Idempotent: stops the writer and completes the emitter (off the caller's thread, which may be a poller). */
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        queue.clear();
        if (Thread.currentThread() == writer) {
            completeEmitter();
        } else {
            handle.cancel();
            Thread.ofVirtual().name("telemetry-sse-complete").start(this::completeEmitter);
        }
    }

    boolean isClosed() {
        return closed.get();
    }

    private void drain() {
        writer = Thread.currentThread();
        try {
            while (!closed.get()) {
                emitter.send(queue.take());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            // client gone or emitter already completed
        } finally {
            close();
        }
    }

    private void completeEmitter() {
        try {
            emitter.complete();
        } catch (IllegalStateException ignored) {
            // already completed
        }
    }
}
