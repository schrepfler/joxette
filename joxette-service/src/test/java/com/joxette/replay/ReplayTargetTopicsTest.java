package com.joxette.replay;

import com.joxette.api.error.ValidationException;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.KafkaTopicAdmin;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** {@code PRESERVE} partition counts are checked before a stream replay's SSE response opens. */
class ReplayTargetTopicsTest {

    @ParameterizedTest(name = "{0}: source {1}, target {2}")
    @CsvSource({
            "PRESERVE,3,3,ok",
            "PRESERVE,3,2,400",
            "MODULO,3,2,ok",
            "DEFAULT,3,2,ok"})
    void preserveNeedsEqualPartitionCounts(PartitionStrategy strategy, int source, int target, String outcome)
            throws Exception {
        KafkaTopicAdmin admin = mock(KafkaTopicAdmin.class);
        ConfigRepository config = mock(ConfigRepository.class);
        when(config.listSources("order")).thenReturn(List.of(new EntitySourceConfig("order", "orders.events", null, List.of())));
        when(admin.partitionCount(isNull(), org.mockito.ArgumentMatchers.eq("orders.events"))).thenReturn(source);
        when(admin.partitionCount(isNull(), org.mockito.ArgumentMatchers.eq("out"))).thenReturn(target);
        ReplayToTopicRequest req = new ReplayToTopicRequest("out", null, null, null, null, null, null, Map.of(), strategy);

        ReplayTargetTopics topics = new ReplayTargetTopics(admin, config);
        if (outcome.equals("ok")) {
            assertThatCode(() -> topics.checkPreserve(req, "order")).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> topics.checkPreserve(req, "order"))
                    .isInstanceOf(ValidationException.class)
                    .hasMessageContaining("PRESERVE");
        }
    }
}
