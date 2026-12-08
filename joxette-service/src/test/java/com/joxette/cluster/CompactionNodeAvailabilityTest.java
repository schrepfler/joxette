package com.joxette.cluster;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompactionNodeAvailabilityTest {

    private final AtomicLong now = new AtomicLong(1_000_000L);
    private ListAppender<ILoggingEvent> appender;
    private Logger logger;

    @BeforeEach
    void captureLogs() {
        logger = (Logger) LoggerFactory.getLogger(CompactionNodeAvailability.class);
        appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void detach() {
        logger.detachAppender(appender);
    }

    private static JoxetteProperties props(JoxetteProperties.ClusteringMode mode, String... roles) {
        JoxetteProperties p = new JoxetteProperties();
        p.getClustering().setMode(mode);
        p.setRoles(List.of(roles));
        return p;
    }

    private static ClusterEventListener.MemberView member(String addr, String status, boolean reachable, String... roles) {
        return new ClusterEventListener.MemberView(addr, status, reachable, Set.of(roles));
    }

    private long warnings() {
        return appender.list.stream().filter(e -> e.getLevel() == Level.WARN).count();
    }

    // ---------------------------------------------------------------------
    // pekko-management: availability comes from the membership
    // ---------------------------------------------------------------------

    static Stream<Arguments> memberships() {
        return Stream.of(
                Arguments.of(List.of(member("a", "up", true, "recorder", "dc-default"),
                                     member("b", "up", true, "compaction", "dc-default")), true),
                Arguments.of(List.of(member("a", "up", true, "recorder", "dc-default")), false),
                Arguments.of(List.of(member("a", "up", true, "recorder"),
                                     member("b", "up", false, "compaction")), false),   // unreachable
                Arguments.of(List.of(member("a", "up", true, "recorder"),
                                     member("b", "joining", true, "compaction")), false), // not Up yet
                Arguments.of(List.of(member("a", "up", true, "recorder"),
                                     member("b", "leaving", true, "compaction")), false));
    }

    @ParameterizedTest
    @MethodSource("memberships")
    void pekkoManagement_availableOnlyWithAReachableUpCompactionMember(
            List<ClusterEventListener.MemberView> members, boolean expected) {
        var a = new CompactionNodeAvailability(
                props(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "recorder"), now::get);
        a.onMembership(members);
        assertThat(a.available()).isEqualTo(expected);
        assertThat(warnings()).isEqualTo(expected ? 0 : 1);
    }

    @Test
    void pekkoManagement_warnIsRateLimitedAcrossMembershipChanges() {
        var a = new CompactionNodeAvailability(
                props(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "replay"), now::get);
        var noCompaction = List.of(member("a", "up", true, "replay"));

        a.onMembership(noCompaction);
        now.addAndGet(60_000);
        a.onMembership(noCompaction);
        a.onMembership(noCompaction);
        assertThat(warnings()).isEqualTo(1);

        now.addAndGet(CompactionNodeAvailability.WARN_INTERVAL.toMillis());
        a.onMembership(noCompaction);
        assertThat(warnings()).isEqualTo(2);
    }

    @Test
    void pekkoManagement_noWarnBeforeAnyMemberIsUp() {
        var a = new CompactionNodeAvailability(
                props(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "recorder"), now::get);
        a.onMembership(List.of(member("a", "joining", true, "recorder")));
        assertThat(a.available()).isFalse();
        assertThat(warnings()).isZero();
    }

    @Test
    void pekkoManagement_triggerOnNodeWithoutRoleRoutesWhileACompactionMemberIsUp() {
        var a = new CompactionNodeAvailability(
                props(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "replay"), now::get);
        a.onMembership(List.of(member("a", "up", true, "replay"), member("b", "up", true, "compaction")));
        assertThatCode(a::requireAvailableForTrigger).doesNotThrowAnyException();
    }

    @Test
    void pekkoManagement_triggerWithNoCompactionMemberIs503() {
        var a = new CompactionNodeAvailability(
                props(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "replay"), now::get);
        a.onMembership(List.of(member("a", "up", true, "replay")));
        assertThatThrownBy(a::requireAvailableForTrigger)
                .isInstanceOf(UpstreamUnavailableException.class)
                .hasMessageContaining("compaction");
    }

    // ---------------------------------------------------------------------
    // catalog mode: availability is this node's own role; no WARN
    // ---------------------------------------------------------------------

    @ParameterizedTest(name = "roles={0} -> available={1}")
    @CsvSource({
            "compaction, true",
            "all,        true",
            "recorder,   false",
            "replay,     false"
    })
    void catalog_availabilityIsTheLocalRole(String role, boolean expected) {
        var a = new CompactionNodeAvailability(props(JoxetteProperties.ClusteringMode.CATALOG, role), now::get);
        a.onMembership(List.of(member("self", "up", true, role)));
        assertThat(a.available()).isEqualTo(expected);
        assertThat(warnings()).isZero();
        if (expected) {
            assertThatCode(a::requireAvailableForTrigger).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(a::requireAvailableForTrigger)
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("'compaction' role");
        }
    }

    // ---------------------------------------------------------------------
    // catalog mode: cluster-level availability from the joxette_instances registry
    // ---------------------------------------------------------------------

    private static InstanceRecord row(String id, String status, List<String> roles) {
        return new InstanceRecord(id, true, true, "QUACK", java.time.Instant.EPOCH, java.time.Instant.EPOCH,
                java.util.Map.of(), status, roles);
    }

    static Stream<Arguments> registries() {
        return Stream.of(
                Arguments.of(List.of(row("self:1", "alive", List.of("recorder")),
                                     row("cmp:1", "alive", List.of("compaction"))), true),
                Arguments.of(List.of(row("self:1", "alive", List.of("recorder")),
                                     row("cmp:1", "stale", List.of("compaction"))), false),
                Arguments.of(List.of(row("self:1", "alive", List.of("recorder")),
                                     row("old:1", "alive", null)), true),          // legacy row: every role
                Arguments.of(List.of(row("self:1", "alive", List.of("recorder")),
                                     row("rep:1", "alive", List.of("replay"))), false));
    }

    @ParameterizedTest
    @MethodSource("registries")
    void catalog_availabilityIsSomeLiveInstanceWithTheRole(List<InstanceRecord> rows, boolean expected) {
        var a = new CompactionNodeAvailability(props(JoxetteProperties.ClusteringMode.CATALOG, "recorder"), now::get);
        a.onRegistry(rows);
        assertThat(a.available()).isEqualTo(expected);
        assertThat(warnings()).as("one snapshot, inside the startup grace: never a WARN").isZero();
        // Without a trigger endpoint a catalog-mode node without the role answers 503 either way.
        assertThat(a.forwardEndpoint()).isNull();
        assertThatThrownBy(a::requireAvailableForTrigger).isInstanceOf(UpstreamUnavailableException.class);
    }

    @Test
    void catalog_noWarnWhileThisNodeHasTheRole() {
        var a = new CompactionNodeAvailability(props(JoxetteProperties.ClusteringMode.CATALOG, "compaction"), now::get);
        a.onRegistry(List.of(row("self:1", "alive", List.of("compaction"))));
        a.onRegistry(List.of());
        assertThat(a.available()).isTrue();
        assertThat(warnings()).isZero();
    }

    @Test
    void catalog_warnNeedsThreeMissingHeartbeatsAfterTheGrace_thenIsRateLimited() {
        var a = new CompactionNodeAvailability(props(JoxetteProperties.ClusteringMode.CATALOG, "recorder"), now::get);
        var none = List.of(row("self:1", "alive", List.of("recorder")));
        // Inside the startup grace: no WARN however many heartbeats miss it.
        for (int i = 0; i < 4; i++) { a.onRegistry(none); now.addAndGet(20_000); }
        assertThat(warnings()).isZero();

        now.addAndGet(CompactionNodeAvailability.STARTUP_GRACE.toMillis());
        a.onRegistry(List.of(row("cmp:1", "alive", List.of("compaction"))));   // back: counter resets
        a.onRegistry(none);
        a.onRegistry(none);
        assertThat(warnings()).as("two misses").isZero();
        a.onRegistry(none);
        assertThat(warnings()).as("third consecutive miss").isEqualTo(1);
        now.addAndGet(30_000);
        a.onRegistry(none);
        assertThat(warnings()).as("rate limited").isEqualTo(1);
        now.addAndGet(CompactionNodeAvailability.WARN_INTERVAL.toMillis());
        a.onRegistry(none);
        assertThat(warnings()).isEqualTo(2);
    }

    @ParameterizedTest(name = "roles={0}, endpoint={1} -> forward to {2}")
    @CsvSource(nullValues = "NONE", value = {
            "recorder,   http://joxette-compaction:8080, http://joxette-compaction:8080",
            "recorder,   NONE,                           NONE",
            "compaction, http://joxette-compaction:8080, NONE"
    })
    void catalog_forwardEndpoint(String role, String endpoint, String expected) {
        JoxetteProperties p = props(JoxetteProperties.ClusteringMode.CATALOG, role);
        p.getCompaction().setTriggerEndpoint(endpoint);
        assertThat(new CompactionNodeAvailability(p, now::get).forwardEndpoint()).isEqualTo(expected);
    }

    @Test
    void pekkoManagement_neverForwards() {
        JoxetteProperties p = props(JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT, "recorder");
        p.getCompaction().setTriggerEndpoint("http://joxette-compaction:8080");
        assertThat(new CompactionNodeAvailability(p, now::get).forwardEndpoint()).isNull();
    }

    @Test
    void catalog_triggerDetailNamesTheEndpointAndLiveCompactionInstances() {
        JoxetteProperties p = props(JoxetteProperties.ClusteringMode.CATALOG, "replay");
        p.getCompaction().setTriggerEndpoint("http://joxette-compaction:8080");
        var a = new CompactionNodeAvailability(p, now::get);
        a.onRegistry(List.of(row("self:1", "alive", List.of("replay")),
                             row("cmp-0:7", "alive", List.of("compaction"))));
        assertThatThrownBy(a::requireAvailableForTrigger)
                .isInstanceOf(UpstreamUnavailableException.class)
                .hasMessageContaining("http://joxette-compaction:8080/v1/compaction/trigger")
                .hasMessageContaining("cmp-0:7");
    }
}
