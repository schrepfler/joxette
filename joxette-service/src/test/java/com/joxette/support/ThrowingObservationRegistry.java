package com.joxette.support;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;

/** An {@link ObservationRegistry} whose only handler throws when an observation starts. */
public final class ThrowingObservationRegistry {

    private ThrowingObservationRegistry() {}

    public static ObservationRegistry throwingOnStart() {
        ObservationRegistry registry = ObservationRegistry.create();
        registry.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public void onStart(Observation.Context context) {
                throw new IllegalStateException("observation handler failed on start");
            }

            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }
        });
        return registry;
    }
}
