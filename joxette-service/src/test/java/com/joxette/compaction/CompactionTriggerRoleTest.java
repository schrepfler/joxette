package com.joxette.compaction;

import com.joxette.api.error.ErrorCodes;
import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.cluster.ClusterEventListener;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code POST /compaction/trigger} goes to the compaction singleton whenever a compaction node is
 * available (in pekko-management mode that may be another member), and answers 503 without asking
 * the singleton when none is: a catalog-mode node without the role, or a pekko-management cluster
 * with no reachable Up {@code compaction} member.
 */
class CompactionTriggerRoleTest {

    private static ActorTestKit kit;

    @BeforeAll
    static void start() {
        kit = ActorTestKit.create();
    }

    @AfterAll
    static void stop() {
        kit.shutdownTestKit();
    }

    private static ClusterEventListener.MemberView member(String addr, String... roles) {
        return new ClusterEventListener.MemberView(addr, "up", true, Set.of(roles));
    }

    static Stream<Arguments> cases() {
        return Stream.of(
                // mode, local roles, cluster members, accepted
                Arguments.of(JoxetteProperties.ClusteringMode.CATALOG, "compaction",
                        List.of(member("self", "compaction")), true),
                Arguments.of(JoxetteProperties.ClusteringMode.CATALOG, "recorder",
                        List.of(member("self", "recorder")), false),
                Arguments.of(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "replay",
                        List.of(member("self", "replay"), member("other", "compaction")), true),
                Arguments.of(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "replay",
                        List.of(member("self", "replay")), false));
    }

    @ParameterizedTest(name = "{0} roles={1} -> accepted={3}")
    @MethodSource("cases")
    void triggerRoutesOrRejects(JoxetteProperties.ClusteringMode mode, String roles,
                                List<ClusterEventListener.MemberView> members, boolean accepted) throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        props.getClustering().setMode(mode);
        props.setRoles(List.of(roles));
        CompactionNodeAvailability availability = new CompactionNodeAvailability(props);
        availability.onMembership(members);

        TestProbe<CompactionSingletonActor.CompactionCommand> asked = kit.createTestProbe();
        CompactionRun run = new CompactionRun(1L, Instant.parse("2026-12-08T03:00:00Z"), null,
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
                singleton, kit.system(), props, tasks, mock(CompactionLockManager.class), availability,
                new CompactionTriggerForwarder());
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();

        if (accepted) {
            mvc.perform(post("/compaction/trigger"))
               .andExpect(status().isAccepted())
               .andExpect(jsonPath("$.id").value(1));
            asked.expectMessageClass(CompactionSingletonActor.TriggerCompaction.class);
        } else {
            mvc.perform(post("/compaction/trigger"))
               .andExpect(status().isServiceUnavailable())
               .andExpect(jsonPath("$.errorCode").value(ErrorCodes.UPSTREAM_UNAVAILABLE))
               .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("compaction")));
            asked.expectNoMessage(Duration.ofMillis(200));
        }
    }
}
