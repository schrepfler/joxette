package com.joxette.reroute;

import org.springframework.stereotype.Component;

/**
 * PLACEHOLDER: does nothing, so a submitted job stays {@code PENDING}. Task 8 replaces this bean with
 * {@code LocalRerouteRunner}; delete this class then.
 */
@Component
class NoopRerouteRunner implements RerouteRunner {

    @Override
    public void start(String jobId) {
        // intentionally empty
    }
}
