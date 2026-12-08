package com.joxette.compaction;

import com.joxette.api.error.ErrorCodes;
import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.cluster.CompactionNodeAvailability;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.reconciliation.ReconciliationService;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.client.RestClient;

import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withException;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Catalog mode: a node without the {@code compaction} role forwards {@code POST /compaction/trigger}
 * to {@code joxette.compaction.trigger-endpoint} and relays the answer; a node with the role, or
 * without an endpoint, never forwards.
 */
class CompactionTriggerForwardingTest {

    private static final String ENDPOINT = "http://joxette-compaction:8080";
    private static final String URL = ENDPOINT + "/v1/compaction/trigger";

    private static ActorTestKit kit;

    @BeforeAll
    static void start() {
        kit = ActorTestKit.create();
    }

    @AfterAll
    static void stop() {
        kit.shutdownTestKit();
    }

    private record Setup(MockMvc mvc, MockRestServiceServer upstream,
                         TestProbe<CompactionSingletonActor.CompactionCommand> asked) {}

    private Setup setup(String role, String endpoint) {
        JoxetteProperties props = new JoxetteProperties();
        props.setRoles(List.of(role));
        props.getCompaction().setTriggerEndpoint(endpoint);
        CompactionNodeAvailability availability = new CompactionNodeAvailability(props);

        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer upstream = MockRestServiceServer.bindTo(builder).build();
        CompactionTriggerForwarder forwarder = new CompactionTriggerForwarder(builder);

        TestProbe<CompactionSingletonActor.CompactionCommand> asked = kit.createTestProbe();
        CompactionRun run = new CompactionRun(5L, Instant.parse("2026-12-08T03:00:00Z"), null,
                RunStatus.RUNNING, TriggerSource.MANUAL, null, 0, 0, 0L, 0L, null);
        ActorRef<CompactionSingletonActor.CompactionCommand> singleton = kit.spawn(
                Behaviors.receiveMessage(cmd -> {
                    asked.getRef().tell(cmd);
                    if (cmd instanceof CompactionSingletonActor.TriggerCompaction t) {
                        t.replyTo().tell(new CompactionSingletonActor.CompactionAccepted(run));
                    }
                    return Behaviors.same();
                }));
        BackgroundTaskRegistry tasks = new BackgroundTaskRegistry();
        tasks.start();
        CompactionController controller = new CompactionController(
                mock(CompactionService.class), mock(RetentionService.class), mock(ReconciliationService.class),
                singleton, kit.system(), props, tasks, mock(CompactionLockManager.class), availability, forwarder);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
        return new Setup(mvc, upstream, asked);
    }

    @Test
    void forwardsBodyAndAuthHeader_andRelaysTheAcceptedRun() throws Exception {
        Setup s = setup("replay", ENDPOINT);
        s.upstream().expect(requestTo(URL))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("X-Joxette-Forwarded", "1"))
                .andExpect(header("X-API-Key", "secret"))
                .andExpect(content().json("{\"targets\":[\"order\"]}"))
                .andRespond(withStatus(HttpStatus.ACCEPTED).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"id\":42,\"status\":\"running\"}"));

        s.mvc().perform(post("/compaction/trigger").header("X-API-Key", "secret")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"targets\":[\"order\"]}"))
               .andExpect(status().isAccepted())
               .andExpect(jsonPath("$.id").value(42));
        s.upstream().verify();
        s.asked().expectNoMessage(Duration.ofMillis(100));
    }

    @ParameterizedTest(name = "upstream {0} is relayed")
    @CsvSource({"409, ERR_CONFLICT", "400, ERR_VALIDATION", "503, ERR_UPSTREAM_UNAVAILABLE"})
    void relaysUpstreamProblemDetailUnchanged(int status, String code) throws Exception {
        Setup s = setup("recorder", ENDPOINT);
        String problem = "{\"type\":\"https://joxette.dev/problems/x\",\"status\":" + status
                + ",\"detail\":\"from the compaction tier\",\"errorCode\":\"" + code + "\"}";
        s.upstream().expect(requestTo(URL))
                .andRespond(withStatus(HttpStatus.valueOf(status))
                        .contentType(MediaType.APPLICATION_PROBLEM_JSON).body(problem));

        s.mvc().perform(post("/compaction/trigger"))
               .andExpect(status().is(status))
               .andExpect(jsonPath("$.errorCode").value(code))
               .andExpect(jsonPath("$.detail").value("from the compaction tier"));
        s.upstream().verify();
    }

    @Test
    void timeoutBecomes503NamingTheEndpoint() throws Exception {
        Setup s = setup("recorder", ENDPOINT);
        s.upstream().expect(requestTo(URL)).andRespond(withException(new SocketTimeoutException("Read timed out")));

        s.mvc().perform(post("/compaction/trigger"))
               .andExpect(status().isServiceUnavailable())
               .andExpect(jsonPath("$.errorCode").value(ErrorCodes.UPSTREAM_UNAVAILABLE))
               .andExpect(jsonPath("$.detail").value(containsString(URL)));
    }

    @Test
    void alreadyForwardedRequestIsNotForwardedAgain() throws Exception {
        Setup s = setup("recorder", ENDPOINT);
        s.mvc().perform(post("/compaction/trigger").header("X-Joxette-Forwarded", "1"))
               .andExpect(status().isServiceUnavailable())
               .andExpect(jsonPath("$.detail").value(containsString("forwarded")));
        s.upstream().verify();   // no request went out
    }

    @Test
    void noEndpointKeepsThe503() throws Exception {
        Setup s = setup("recorder", null);
        s.mvc().perform(post("/compaction/trigger"))
               .andExpect(status().isServiceUnavailable())
               .andExpect(jsonPath("$.detail").value(containsString("/v1/compaction/trigger")));
        s.upstream().verify();
        s.asked().expectNoMessage(Duration.ofMillis(100));
    }

    @ParameterizedTest(name = "role node, forwarded header={0}: runs locally")
    @CsvSource({"false", "true"})
    void compactionNodeNeverForwards(boolean forwardedHeader) throws Exception {
        Setup s = setup("compaction", ENDPOINT);
        var req = post("/compaction/trigger");
        if (forwardedHeader) req = req.header("X-Joxette-Forwarded", "1");
        s.mvc().perform(req)
               .andExpect(status().isAccepted())
               .andExpect(jsonPath("$.id").value(5));
        s.upstream().verify();
        s.asked().expectMessageClass(CompactionSingletonActor.TriggerCompaction.class);
    }
}
