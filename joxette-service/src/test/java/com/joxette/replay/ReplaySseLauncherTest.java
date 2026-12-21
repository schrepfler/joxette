package com.joxette.replay;

import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;

/** A replay whose work throws ends its SSE stream with an {@code event: error} frame. */
class ReplaySseLauncherTest {

    private ActorTestKit kit;
    private ExecutorService vts;
    private MockMvc mvc;

    @RestController
    static class TestController {
        private final ReplaySseLauncher launcher;

        TestController(ReplaySseLauncher launcher) {
            this.launcher = launcher;
        }

        @GetMapping("/fail")
        SseEmitter fail() {
            return launcher.start("src", "dst", progress -> {
                throw new IllegalStateException("cannot load order/e1");
            });
        }

        @GetMapping("/ok")
        SseEmitter ok() {
            return launcher.start("src", "dst", progress ->
                    progress.accept(new ReplayProgress("completed", "dst", 1, 0, null, null)));
        }
    }

    @BeforeEach
    void setUp() {
        kit = ActorTestKit.create();
        ActorRef<ReplayCoordinatorActor.Cmd> coordinator = kit.spawn(ReplayCoordinatorActor.create(), "coordinator");
        vts = Executors.newVirtualThreadPerTaskExecutor();
        ReplaySseLauncher launcher = new ReplaySseLauncher(coordinator, kit.system(), vts);
        mvc = MockMvcBuilders.standaloneSetup(new TestController(launcher)).build();
    }

    @AfterEach
    void tearDown() {
        vts.close();
        kit.shutdownTestKit();
    }

    @Test
    void failingWorkSendsAnErrorEventAndEndsTheStream() throws Exception {
        MvcResult result = mvc.perform(get("/fail")).andExpect(request().asyncStarted()).andReturn();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(result.getResponse().getContentAsString())
                        .contains("event:error")
                        .contains("\"errorCode\":\"ERR_INTERNAL\"")
                        .contains("\"status\":500"));
        await().atMost(Duration.ofSeconds(5)).until(() -> hasConcurrentResult(result));
    }

    @Test
    void normalWorkCompletesWithoutAnErrorEvent() throws Exception {
        MvcResult result = mvc.perform(get("/ok")).andExpect(request().asyncStarted()).andReturn();
        await().atMost(Duration.ofSeconds(5)).until(() -> hasConcurrentResult(result));
        assertThat(result.getResponse().getContentAsString()).contains("\"status\":\"completed\"").doesNotContain("event:error");
    }

    private static boolean hasConcurrentResult(MvcResult result) {
        try {
            result.getAsyncResult(0);
            return true;
        } catch (IllegalStateException e) {
            return false;
        }
    }
}
