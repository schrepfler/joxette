package com.joxette.erasure;

import org.springframework.context.ApplicationEventPublisher;

/**
 * Rows of {@code entity_<entityType>} were (or may have been) removed in this process: a GDPR entity delete, an entity
 * truncate, an entity-type delete or an entity retention run. Published when the operation ends, successful or not, so
 * caches of the type's rows (the SOL preview's pages) drop them.
 */
public record EntityRowsRemoved(String entityType) {

    /** Publishes the event on {@code publisher}; null (a service built without Spring) does nothing. */
    public static void publish(ApplicationEventPublisher publisher, String entityType) {
        if (publisher != null && entityType != null) publisher.publishEvent(new EntityRowsRemoved(entityType));
    }
}
