package com.joxette.cluster;

import com.joxette.compaction.CompactionSingletonActor;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.PekkoConfig;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.ClusterSingleton;
import org.apache.pekko.cluster.typed.Join;
import org.apache.pekko.cluster.typed.SingletonActor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Configured {@code joxette.roles} reach Pekko membership ({@code Member.getRoles()}), the
 * membership listener derives compaction-node availability from them, and the compaction
 * singleton is restricted to the {@code compaction} role.
 */
class ClusterRolesIntegrationTest {

    private ActorTestKit kit;

    @AfterEach
    void tearDown() {
        if (kit != null) kit.shutdownTestKit();
    }

    private ActorTestKit startSelfJoinedNode(JoxetteProperties props) {
        Config config = PekkoConfig.rolesOverlay(props.effectiveRoles())
                .withFallback(ConfigFactory.load("pekko"));
        kit = ActorTestKit.create("joxette", config);
        Cluster cluster = Cluster.get(kit.system());
        cluster.manager().tell(Join.create(cluster.selfMember().address()));
        await().atMost(Duration.ofSeconds(15))
                .until(() -> cluster.selfMember().status().equals(MemberStatus.up()));
        return kit;
    }

    private static JoxetteProperties props(String roles) {
        JoxetteProperties p = new JoxetteProperties();
        p.getClustering().setMode(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT);
        p.setRoles(Arrays.asList(roles.split(",")));
        return p;
    }

    @ParameterizedTest(name = "roles={0} -> compaction node available={1}")
    @CsvSource({
            "'recorder,entity-router', false",
            "replay,                   false",
            "compaction,               true",
            "all,                      true"
    })
    void memberRolesReflectConfiguredRoles(String roles, boolean compactionAvailable) {
        JoxetteProperties props = props(roles);
        startSelfJoinedNode(props);
        CompactionNodeAvailability availability = new CompactionNodeAvailability(props);
        ClusterEventListener listener = new ClusterEventListener(kit.system(), availability);
        listener.start();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            List<ClusterEventListener.MemberView> members = listener.currentMembers();
            assertThat(members).hasSize(1);
            assertThat(members.getFirst().status()).isEqualTo("up");
            assertThat(members.getFirst().roles()).containsAll(props.effectiveRoles());
            assertThat(availability.available()).isEqualTo(compactionAvailable);
        });
    }

    @Test
    void compactionSingletonSettingsCarryTheCompactionRole() {
        startSelfJoinedNode(props("recorder"));
        SingletonActor<CompactionSingletonActor.CompactionCommand> spec =
                PekkoConfig.compactionSingletonActor(kit.system(), Behaviors.empty());
        assertThat(spec.settings().isDefined()).isTrue();
        assertThat(spec.settings().get().role().get()).isEqualTo("compaction");
    }

    @Test
    void compactionSingletonStartsOnANodeWithTheRole() {
        startSelfJoinedNode(props("compaction"));
        TestProbe<String> started = kit.createTestProbe();
        ClusterSingleton.get(kit.system()).init(PekkoConfig.compactionSingletonActor(kit.system(),
                Behaviors.setup(ctx -> {
                    started.getRef().tell("started");
                    return Behaviors.empty();
                })));
        started.expectMessage(Duration.ofSeconds(10), "started");
    }

    @Test
    void compactionSingletonDoesNotStartOnANodeWithoutTheRole() {
        startSelfJoinedNode(props("recorder"));
        TestProbe<String> started = kit.createTestProbe();
        ClusterSingleton.get(kit.system()).init(PekkoConfig.compactionSingletonActor(kit.system(),
                Behaviors.setup(ctx -> {
                    started.getRef().tell("started");
                    return Behaviors.empty();
                })));
        // The singleton manager hands over within a second or two on a role node (see the
        // positive test); give it ample time here and require silence.
        started.expectNoMessage(Duration.ofSeconds(3));
    }
}
