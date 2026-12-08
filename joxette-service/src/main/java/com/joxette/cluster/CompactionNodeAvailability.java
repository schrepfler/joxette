package com.joxette.cluster;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.NodeRoles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.function.LongSupplier;

/**
 * Whether a node that can run the compaction singleton is available.
 *
 * <ul>
 *   <li>{@code catalog} mode: every process is its own one-member cluster and triggers are never
 *       routed to another process, so the answer is this node's own {@code compaction} role.</li>
 *   <li>{@code pekko-management} mode: the singleton is restricted to the {@code compaction} role,
 *       so the answer is whether any reachable, Up member has it. {@link ClusterEventListener}
 *       feeds membership changes in; when none has the role a WARN is logged, at most once per
 *       {@link #WARN_INTERVAL}.</li>
 * </ul>
 *
 * <p>Reported under {@code GET /health} ({@code compactionNodeAvailable}); it never makes the node
 * unhealthy. {@code POST /compaction/trigger} answers 503 when it is false.
 */
@Component
public class CompactionNodeAvailability {

    private static final Logger log = LoggerFactory.getLogger(CompactionNodeAvailability.class);

    static final Duration WARN_INTERVAL = Duration.ofMinutes(5);

    private final JoxetteProperties props;
    private final LongSupplier clock;

    private volatile boolean clusterHasCompactionMember;
    private long lastWarnAt = Long.MIN_VALUE;
    private boolean warned;

    @Autowired
    public CompactionNodeAvailability(JoxetteProperties props) {
        this(props, System::currentTimeMillis);
    }

    CompactionNodeAvailability(JoxetteProperties props, LongSupplier clock) {
        this.props = props;
        this.clock = clock;
    }

    private boolean pekkoManagement() {
        return props.getClustering().getMode() == JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT;
    }

    /** True when this node has the {@code compaction} role. */
    public boolean localNodeHasRole() {
        return props.hasRole(NodeRoles.COMPACTION);
    }

    /** See the class doc for what "available" means in each clustering mode. */
    public boolean available() {
        return pekkoManagement() ? clusterHasCompactionMember : localNodeHasRole();
    }

    /**
     * Called on every membership or reachability change with the full current membership.
     * Normally called only from the listener actor's mailbox; synchronized so tests and any other
     * caller see consistent WARN state.
     */
    public synchronized void onMembership(Collection<ClusterEventListener.MemberView> members) {
        boolean anyUp = false;
        boolean found = false;
        for (ClusterEventListener.MemberView m : members) {
            if (!"up".equals(m.status())) continue;
            anyUp = true;
            if (m.reachable() && m.roles() != null && m.roles().contains(NodeRoles.COMPACTION)) found = true;
        }
        clusterHasCompactionMember = found;
        if (!pekkoManagement()) return;

        if (found) {
            if (warned) {
                log.info("A reachable cluster member with the 'compaction' role is available again; "
                        + "the compaction singleton can run");
                warned = false;
            }
            return;
        }
        if (!anyUp) return; // cluster still forming
        long now = clock.getAsLong();
        if (lastWarnAt == Long.MIN_VALUE || now - lastWarnAt >= WARN_INTERVAL.toMillis()) {
            lastWarnAt = now;
            warned = true;
            log.warn("No reachable, Up cluster member has the 'compaction' role ({} member(s) known): "
                    + "scheduled and threshold compaction will not run and POST /compaction/trigger "
                    + "answers 503 until one joins. Set joxette.roles (JOXETTE_ROLES) to include "
                    + "'compaction' on at least one node.", members.size());
        }
    }

    /**
     * Throws a 503 when no compaction node is available, so a manual trigger fails fast instead of
     * waiting out the singleton-proxy ask timeout.
     */
    public void requireAvailableForTrigger() {
        if (available()) return;
        if (pekkoManagement()) {
            throw new UpstreamUnavailableException(
                    "No compaction node available: no reachable, Up cluster member has the 'compaction' "
                    + "role, so the compaction singleton cannot run. Start a node whose joxette.roles "
                    + "includes 'compaction'.");
        }
        throw new UpstreamUnavailableException(
                "No compaction node available: this node's roles are " + props.effectiveRoles()
                + " (no 'compaction' role) and in joxette.clustering.mode=catalog triggers are not "
                + "routed to other nodes. Send POST /compaction/trigger to a node with the 'compaction' role.");
    }
}
