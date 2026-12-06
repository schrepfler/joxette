package com.joxette.api.sse;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class SseEventWriterTest {

    BackgroundTaskRegistry registry;
    StubEmitter emitter;

    @BeforeEach
    void setUp() {
        registry = new BackgroundTaskRegistry();
        registry.start();
        emitter = new StubEmitter();
    }

    @AfterEach
    void tearDown() {
        emitter.release.countDown();
        registry.stop();
    }

    @Test
    void offerReturnsImmediatelyWhileTheEmitterBlocks() throws Exception {
        emitter.blockSends = true;
        SseEventWriter writer = writer();

        writer.event("a", "1");                       // taken by the writer, which then blocks in send
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> emitter.sendStarted.get() == 1);
        for (int i = 0; i < 100; i++) writer.event("b", "2");   // would deadlock the test if offer blocked

        assertThat(writer.isClosed()).isFalse();
    }

    @Test
    void overflowClosesTheWriterAndLaterOffersThrow() throws Exception {
        emitter.blockSends = true;
        SseEventWriter writer = writer();
        writer.event("first", "x");
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> emitter.sendStarted.get() == 1);

        for (int i = 0; i < SseEventWriter.CAPACITY; i++) writer.event("e", "x");
        assertThatThrownBy(() -> writer.event("overflow", "x")).isInstanceOf(IOException.class);

        assertThat(writer.isClosed()).isTrue();
        assertThatThrownBy(() -> writer.comment("again")).isInstanceOf(IOException.class);
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> emitter.completed.get() == 1);
    }

    @Test
    void writesEventsInOrder() throws Exception {
        SseEventWriter writer = writer();
        List<SseEmitter.SseEventBuilder> sent = new java.util.ArrayList<>();
        for (int i = 0; i < 50; i++) {
            SseEmitter.SseEventBuilder b = SseEmitter.event().name("n" + i).data("d");
            sent.add(b);
            writer.offer(b);
        }

        await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> assertThat(emitter.sent).containsExactlyElementsOf(sent));
    }

    @Test
    void aFailedWriteClosesTheWriterAndCompletesTheEmitter() throws Exception {
        emitter.failSends = true;
        SseEventWriter writer = writer();
        writer.event("a", "1");

        await().atMost(java.time.Duration.ofSeconds(5)).until(writer::isClosed);
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> emitter.completed.get() == 1);
        assertThatThrownBy(() -> writer.event("b", "2")).isInstanceOf(IOException.class);
    }

    @Test
    void closeIsIdempotent() throws Exception {
        SseEventWriter writer = writer();

        writer.close();
        writer.close();

        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> emitter.completed.get() >= 1);
        assertThat(emitter.completed.get()).isEqualTo(1);
        assertThatThrownBy(() -> writer.comment("x")).isInstanceOf(IOException.class);
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> registry.getRunningTasks().isEmpty());
    }

    private SseEventWriter writer() {
        return new SseEventWriter(emitter, registry, "test-sse-writer",
                () -> new IllegalStateException("shutting down"));
    }

    @Test
    void aStoppedRegistryRaisesTheInjectedShutdownError() {
        registry.stop();
        assertThatThrownBy(() -> new SseEventWriter(emitter, registry, "test-sse-writer",
                () -> new IllegalStateException("shutting down")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("shutting down");
    }

    static final class StubEmitter extends SseEmitter {
        final List<SseEventBuilder> sent = new CopyOnWriteArrayList<>();
        final AtomicInteger sendStarted = new AtomicInteger();
        final AtomicInteger completed = new AtomicInteger();
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean blockSends;
        volatile boolean failSends;

        StubEmitter() {
            super(0L);
        }

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            sendStarted.incrementAndGet();
            if (failSends) throw new IOException("broken pipe");
            if (blockSends) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            sent.add(builder);
        }

        @Override
        public void complete() {
            completed.incrementAndGet();
        }
    }
}
