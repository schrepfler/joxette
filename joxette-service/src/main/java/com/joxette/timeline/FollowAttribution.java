package com.joxette.timeline;

import com.joxette.index.StampRegistry;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * A follow session's attribution set (spec 8.6): the bus stamps whose {@code metadata.entities} may stand in for the
 * router, by the same rule history applies per request ({@link IndexReadResolver#attribution(ResolvedSource)}: a stamp is
 * trusted only when it routes exactly the entity types the live router routes for its topic today).
 *
 * <p>Refresh rule. The set is resolved when the session opens, on the request's thread. After that a feed re-resolves it,
 * on the feed's own thread while mapping a record, when either
 * <ul>
 *   <li>the stamp registry's {@linkplain StampRegistry#generation() generation} moved: a local router reload invalidates
 *       the registry (its reload listener), and every load replaces the snapshot; or</li>
 *   <li>the registry's TTL has passed since the last resolve, so stamps another node registered (and its config changes,
 *       which reach this node's router as a reload) are picked up as history would pick them up.</li>
 * </ul>
 * The per-record check is two volatile reads and a clock read. The registry is loaded at most once per invalidation or
 * TTL (by {@link StampRegistry#current()}, on the timeline's duplicate connections), never per record and never on the
 * bus's publish worker. The first feed to map a record after an invalidate (or TTL expiry) may therefore load the
 * registry inline on its own virtual thread, delaying that feed's events by the load's duration (bounded by the
 * timeline query timeout). A record stamped by a config the set doesn't trust (yet) falls back to the router, as today. With
 * reads off the set is {@link IndexReadResolver.Attribution#NONE} and the registry is never loaded.
 *
 * <p>The session's matcher dimensions (spec 8.8) are resolved with it, by the same rule and refresh: for each
 * {@code matcher:<type>} of the request, S_T ({@link IndexReadResolver#matcherStamps}), the stamps whose
 * {@code metadata.matched.<type>} a live record may answer from, as history's {@code mx_<type>} column does.
 */
final class FollowAttribution {

    private record State(IndexReadResolver.Attribution attribution, Map<String, Set<String>> matchers, long generation,
                         long resolvedAt) {}

    private final IndexReadResolver resolver;
    private final ResolvedSource src;
    private final List<String> matcherTypes;
    private final long ttlNanos;
    private final LongSupplier clock;
    private volatile State state;

    FollowAttribution(IndexReadResolver resolver, ResolvedSource src) {
        this(resolver, src, List.of());
    }

    /** @param matcherTypes the request's matcher:&lt;type&gt; types ({@link StreamQuery#matcherTypes()}) */
    FollowAttribution(IndexReadResolver resolver, ResolvedSource src, List<String> matcherTypes) {
        this(resolver, src, matcherTypes, StampRegistry.DEFAULT_TTL, System::nanoTime);
    }

    FollowAttribution(IndexReadResolver resolver, ResolvedSource src, Duration ttl, LongSupplier nanoClock) {
        this(resolver, src, List.of(), ttl, nanoClock);
    }

    FollowAttribution(IndexReadResolver resolver, ResolvedSource src, List<String> matcherTypes, Duration ttl,
                      LongSupplier nanoClock) {
        this.resolver = resolver;
        this.src = src;
        this.matcherTypes = List.copyOf(matcherTypes);
        this.ttlNanos = ttl.toNanos();
        this.clock = nanoClock;
        this.state = resolve();
    }

    /** The current set; re-resolved first when the registry's generation moved or the TTL passed. */
    IndexReadResolver.Attribution current() {
        return fresh().attribution();
    }

    /** The session's S_T per matcher type (empty without matcher dimensions or with reads off); refreshed like the set. */
    Map<String, Set<String>> matchers() {
        return fresh().matchers();
    }

    private State fresh() {
        State s = state;
        if (s.generation() != resolver.generation() || clock.getAsLong() - s.resolvedAt() >= ttlNanos) {
            s = resolve();
            state = s;
        }
        return s;
    }

    /**
     * The generation is read before resolving: an invalidate (or this resolve's own load) during the resolve moves it again,
     * so the next record re-resolves once more, from the already loaded snapshot.
     */
    private State resolve() {
        long generation = resolver.generation();
        long at = clock.getAsLong();
        return new State(resolver.attribution(src), resolver.matcherStamps(src, matcherTypes), generation, at);
    }
}
