package com.joxette.config;

import java.util.Collection;
import java.util.Collections;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

/**
 * Node roles ({@code joxette.roles}, env {@code JOXETTE_ROLES}, comma-separated).
 *
 * <p>The effective set is also this node's Pekko cluster roles ({@code pekko.cluster.roles}), so
 * {@code Member.getRoles()} reflects it. Only {@link #COMPACTION} is enforced today: it decides
 * where the compaction singleton, the compaction cron, the file-count monitor and the retention
 * cron run. {@link #RECORDER}, {@link #ENTITY_ROUTER} and {@link #REPLAY} are labels only.
 *
 * <p>Unset, empty, or containing {@link #ALL} means every role, which is how local runs, docker
 * compose and the embedded all-in-one pod behave.
 */
public final class NodeRoles {

    public static final String RECORDER = "recorder";
    public static final String ENTITY_ROUTER = "entity-router";
    public static final String REPLAY = "replay";
    public static final String COMPACTION = "compaction";
    public static final String ALL = "all";

    /** Every concrete role, i.e. what {@link #ALL} expands to. */
    public static final Set<String> ALL_ROLES =
            Collections.unmodifiableSet(new TreeSet<>(Set.of(RECORDER, ENTITY_ROUTER, REPLAY, COMPACTION)));

    private NodeRoles() {}

    /**
     * Normalises configured roles (trimmed, lower-case, blanks dropped) and expands {@code all}.
     * Unknown names are kept, so they still show up in cluster membership.
     *
     * @return a sorted, unmodifiable set
     */
    public static Set<String> effective(Collection<String> configured) {
        TreeSet<String> out = new TreeSet<>();
        if (configured != null) {
            for (String r : configured) {
                if (r == null) continue;
                String n = r.trim().toLowerCase(Locale.ROOT);
                if (!n.isEmpty()) out.add(n);
            }
        }
        if (out.isEmpty() || out.contains(ALL)) return ALL_ROLES;
        return Collections.unmodifiableSet(out);
    }

    /** Configured names that are neither a known role nor {@code all}. */
    public static Set<String> unknown(Collection<String> configured) {
        TreeSet<String> out = new TreeSet<>(effective(configured));
        out.removeAll(ALL_ROLES);
        return out;
    }
}
