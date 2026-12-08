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
import java.util.List;
import java.util.function.LongSupplier;

/**
 * Whether some node that can run compaction is available, cluster-wide, in both clustering modes.
 *
 * <ul>
 *   <li>{@code catalog} mode: every process is its own one-member Pekko cluster, so the answer comes
 *       from the shared {@code joxette_instances} registry: this node has the {@code compaction}
 *       role, or some {@code alive} instance row lists it ({@link InstanceRegistry} pushes each
 *       snapshot in via {@link #onRegistry}). Rows written before roles were recorded count as
 *       having every role.</li>
 *   <li>{@code pekko-management} mode: the singleton is restricted to the {@code compaction} role,
 *       so the answer is whether any reachable, Up member has it ({@link ClusterEventListener}
 *       feeds membership changes into {@link #onMembership}).</li>
 * </ul>
 *
 * <p>When no node has the role a WARN is logged (at most once per {@link #WARN_INTERVAL}; in
 * pekko-management on membership changes, in catalog mode on registry heartbeats, every 30 s,
 * once it has been missing for {@value #MISSING_SNAPSHOTS_BEFORE_WARN} consecutive heartbeats and
 * not within {@link #STARTUP_GRACE} of startup) and an INFO when one is back. Reported under {@code GET /health} ({@code compactionNodeAvailable});
 * it never makes the node unhealthy.
 *
 * <p>{@code POST /compaction/trigger} needs more than availability in catalog mode: triggers are
 * not routed between processes, so a node without the role answers 503 even when another
 * instance has it ({@link #requireAvailableForTrigger}).
 */
@Component
public class CompactionNodeAvailability {

    private static final Logger log = LoggerFactory.getLogger(CompactionNodeAvailability.class);

    static final Duration WARN_INTERVAL = Duration.ofMinutes(5);
    /** catalog mode: no WARN this soon after startup (peers may not have heartbeated yet). */
    static final Duration STARTUP_GRACE = Duration.ofMinutes(2);
    /**
     * catalog mode: consecutive registry snapshots without a compaction instance before the WARN,
     * so the compaction tier's Recreate rollout (old pod gone, new one not yet registered) is quiet.
     */
    static final int MISSING_SNAPSHOTS_BEFORE_WARN = 3;

    private final JoxetteProperties props;
    private final LongSupplier clock;

    private volatile boolean clusterHasCompactionMember;
    private volatile boolean registryHasCompactionInstance;
    private volatile List<String> registryCompactionInstances = List.of();
    private long lastWarnAt = Long.MIN_VALUE;
    private boolean warned;
    private final long createdAt;
    private int consecutiveMissingSnapshots;

    @Autowired
    public CompactionNodeAvailability(JoxetteProperties props) {
        this(props, System::currentTimeMillis);
    }

    CompactionNodeAvailability(JoxetteProperties props, LongSupplier clock) {
        this.props = props;
        this.clock = clock;
        this.createdAt = clock.getAsLong();
    }

    private boolean pekkoManagement() {
        return props.getClustering().getMode() == JoxetteProperties.ClusteringMode.PEKKO_MANAGEMENT;
    }

    /** True when this node has the {@code compaction} role. */
    public boolean localNodeHasRole() {
        return props.hasRole(NodeRoles.COMPACTION);
    }

    /** Cluster-level: see the class doc for how each clustering mode decides. */
    public boolean available() {
        return pekkoManagement()
                ? clusterHasCompactionMember
                : localNodeHasRole() || registryHasCompactionInstance;
    }

    /**
     * pekko-management: called on every membership or reachability change with the full current
     * membership (from the listener actor's mailbox).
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
        report(found, anyUp, true, "No reachable, Up cluster member has the 'compaction' role ("
                + members.size() + " member(s) known)");
    }

    /**
     * catalog mode: called with each successfully read {@code joxette_instances} snapshot (startup
     * and every heartbeat; a failed read is not reported, so the last good snapshot stands).
     * Ignored for availability in pekko-management mode. The WARN needs
     * {@value #MISSING_SNAPSHOTS_BEFORE_WARN} consecutive snapshots without a compaction instance
     * and {@link #STARTUP_GRACE} since startup.
     */
    public synchronized void onRegistry(List<InstanceRecord> instances) {
        List<String> withRole = instances.stream()
                .filter(r -> "alive".equals(r.status()))
                .filter(r -> hasCompactionRole(r.roles()))
                .map(InstanceRecord::instanceId)
                .sorted()
                .toList();
        registryCompactionInstances = withRole;
        registryHasCompactionInstance = !withRole.isEmpty();
        if (pekkoManagement()) return;
        boolean anyAlive = instances.stream().anyMatch(r -> "alive".equals(r.status()));
        boolean found = localNodeHasRole() || !withRole.isEmpty();
        consecutiveMissingSnapshots = found ? 0 : consecutiveMissingSnapshots + 1;
        boolean warnable = consecutiveMissingSnapshots >= MISSING_SNAPSHOTS_BEFORE_WARN
                && clock.getAsLong() - createdAt >= STARTUP_GRACE.toMillis();
        report(found, anyAlive || localNodeHasRole(), warnable, "No live instance in joxette_instances has "
                + "had the 'compaction' role for " + consecutiveMissingSnapshots + " consecutive heartbeats ("
                + instances.size() + " row(s))");
    }

    /** Legacy rows (written before roles were recorded) have null roles: they ran everything. */
    static boolean hasCompactionRole(List<String> roles) {
        return roles == null || roles.isEmpty() || roles.contains(NodeRoles.COMPACTION)
                || roles.contains(NodeRoles.ALL);
    }

    private void report(boolean found, boolean anyLive, boolean warnable, String what) {
        if (found) {
            if (warned) {
                log.info("A node with the 'compaction' role is available again; compaction and retention can run");
                warned = false;
            }
            return;
        }
        if (!anyLive || !warnable) return; // cluster still forming / grace / not missing long enough
        long now = clock.getAsLong();
        if (lastWarnAt == Long.MIN_VALUE || now - lastWarnAt >= WARN_INTERVAL.toMillis()) {
            lastWarnAt = now;
            warned = true;
            log.warn("{}: scheduled compaction, threshold compaction and retention will not run, and "
                    + "POST /compaction/trigger answers 503, until one is available. Set joxette.roles "
                    + "(JOXETTE_ROLES) to include 'compaction' on at least one node.", what);
        }
    }

    /**
     * The endpoint a manual trigger is forwarded to: catalog mode, this node lacks the role and
     * {@code joxette.compaction.trigger-endpoint} is set; otherwise {@code null}.
     */
    public String forwardEndpoint() {
        if (pekkoManagement() || localNodeHasRole()) return null;
        String endpoint = props.getCompaction().getTriggerEndpoint();
        return endpoint == null || endpoint.isBlank() ? null : endpoint.strip();
    }

    /**
     * Throws a 503 when this node cannot have a trigger run: pekko-management with no compaction
     * member (fails fast instead of waiting out the singleton-proxy ask timeout), or catalog mode on
     * a node without the role (triggers are never routed between processes).
     */
    public void requireAvailableForTrigger() {
        if (pekkoManagement()) {
            if (clusterHasCompactionMember) return;
            throw new UpstreamUnavailableException(
                    "No compaction node available: no reachable, Up cluster member has the 'compaction' "
                    + "role, so the compaction singleton cannot run. Start a node whose joxette.roles "
                    + "includes 'compaction'.");
        }
        if (localNodeHasRole()) return;
        StringBuilder detail = new StringBuilder("This node cannot run compaction: its roles are ")
                .append(props.effectiveRoles())
                .append(" (no 'compaction' role) and in joxette.clustering.mode=catalog triggers are not "
                        + "routed to other nodes. ");
        String endpoint = props.getCompaction().getTriggerEndpoint();
        if (endpoint != null && !endpoint.isBlank()) {
            detail.append("Send POST ").append(com.joxette.compaction.CompactionTriggerForwarder.triggerUrl(endpoint))
                  .append(" (the compaction tier).");
        } else {
            detail.append("Send POST /v1/compaction/trigger to a node with the 'compaction' role, or set "
                    + "joxette.compaction.trigger-endpoint to forward it.");
        }
        List<String> instances = registryCompactionInstances;
        if (!instances.isEmpty()) {
            detail.append(" Live instances with the role: ").append(instances).append('.');
        } else {
            detail.append(" No live instance currently has the role.");
        }
        throw new UpstreamUnavailableException(detail.toString());
    }
}
