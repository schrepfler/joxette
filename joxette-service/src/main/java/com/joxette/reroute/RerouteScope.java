package com.joxette.reroute;

import java.util.Set;

/**
 * What a job rewrites (spec 11.2): {@code index} (entity rows' ids, buckets and metadata, the general rows'
 * {@code metadata}/{@code ix_stamp}) and/or {@code messageTypes} (the general rows' {@code message_type} and, for
 * unnamed winning matchers, the entity rows' {@code message_type}). A whole-topic job has every scope the topic
 * supports, as the service stored it.
 */
public record RerouteScope(boolean index, boolean messageTypes) {

    public static final RerouteScope BOTH = new RerouteScope(true, true);

    public RerouteScope {
        if (!index && !messageTypes) throw new IllegalArgumentException("a scope must not be empty");
    }

    /** From the job's {@code scope} names ({@code index}, {@code messageTypes}). */
    public static RerouteScope of(Set<String> names) {
        return new RerouteScope(names.contains("index"), names.contains("messageTypes"));
    }
}
