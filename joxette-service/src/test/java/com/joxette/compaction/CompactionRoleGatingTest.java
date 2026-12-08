package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import java.sql.Connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * The file-count monitor and the retention cron start only on a node with the {@code compaction}
 * role (or {@code all}, the default) and with {@code joxette.compaction.enabled} not false.
 */
class CompactionRoleGatingTest {

    @Configuration
    @EnableConfigurationProperties(JoxetteProperties.class)
    static class Props {}

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(Props.class, CassetteFileCountMonitor.class, RetentionScheduler.class)
            .withBean("healthDuckDbConnection", Connection.class, () -> mock(Connection.class))
            // ConfigRepository and RetentionService are @DependsOn the schema manager; the mocks need nothing.
            .withBean(ConfigRepository.class, () -> mock(ConfigRepository.class), bd -> bd.setDependsOn())
            .withBean(JoxetteMetrics.class, () -> mock(JoxetteMetrics.class))
            .withBean(ThresholdCompactionTrigger.class, () -> mock(ThresholdCompactionTrigger.class))
            .withBean(RetentionService.class, () -> mock(RetentionService.class), bd -> bd.setDependsOn());

    @ParameterizedTest(name = "roles={0}, compaction.enabled={1} -> started={2}")
    @CsvSource(nullValues = "UNSET", value = {
            "UNSET,                  UNSET, true",
            "all,                    UNSET, true",
            "compaction,             UNSET, true",
            "'recorder,compaction',  true,  true",
            "'recorder,entity-router', UNSET, false",
            "replay,                 true,  false",
            "compaction,             false, false",
            "UNSET,                  false, false",
    })
    void monitorAndRetentionCronFollowTheCompactionRole(String roles, String enabled, boolean started) {
        ApplicationContextRunner r = runner;
        if (roles != null) r = r.withPropertyValues("joxette.roles=" + roles);
        if (enabled != null) r = r.withPropertyValues("joxette.compaction.enabled=" + enabled);
        r.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx.getBeanNamesForType(CassetteFileCountMonitor.class).length > 0)
                    .as("CassetteFileCountMonitor").isEqualTo(started);
            assertThat(ctx.getBeanNamesForType(RetentionScheduler.class).length > 0)
                    .as("RetentionScheduler").isEqualTo(started);
        });
    }
}
