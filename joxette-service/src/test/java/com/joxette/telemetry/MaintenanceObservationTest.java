package com.joxette.telemetry;

import com.joxette.compaction.TriggerSource;
import io.micrometer.observation.Observation;
import io.micrometer.observation.tck.TestObservationRegistry;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat;

class MaintenanceObservationTest {

    @Test
    void completedRun_hasTagsAndAttributes() {
        TestObservationRegistry registry = TestObservationRegistry.create();

        Observation obs = MaintenanceObservation.start("joxette.compaction", registry, 7L, TriggerSource.MANUAL);
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("files_processed", 120L);
        attrs.put("targets", List.of("order", "payment"));
        attrs.put("error_message", null);
        MaintenanceObservation.finish(obs, null, attrs);

        assertThat(registry).hasObservationWithNameEqualTo("joxette.compaction").that()
                .hasBeenStarted().hasBeenStopped()
                .hasLowCardinalityKeyValue("trigger", "manual")
                .hasLowCardinalityKeyValue("outcome", "completed")
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("joxette.run.id", "7")
                .hasHighCardinalityKeyValue("files_processed", "120")
                .hasHighCardinalityKeyValue("targets", "order,payment")
                .doesNotHaveHighCardinalityKeyValueWithKey("error_message");
    }

    @Test
    void failedRun_recordsErrorAndFailedOutcome() {
        TestObservationRegistry registry = TestObservationRegistry.create();
        RuntimeException boom = new RuntimeException("boom");

        Observation obs = MaintenanceObservation.start("joxette.retention", registry, 3L, null);
        MaintenanceObservation.finish(obs, boom, Map.of("error_message", "boom"));

        assertThat(registry).hasObservationWithNameEqualTo("joxette.retention").that()
                .hasLowCardinalityKeyValue("trigger", "unknown")
                .hasLowCardinalityKeyValue("outcome", "failed")
                .hasHighCardinalityKeyValue("error_message", "boom")
                .assertThatError().isSameAs(boom);
    }
}
