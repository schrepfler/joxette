package com.joxette.config;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;
import org.springframework.mock.env.MockEnvironment;

import java.util.Map;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class DeprecatedConfigWarnerTest {

    @ParameterizedTest(name = "{0}={1} -> {2}")
    @CsvSource(delimiter = '|', value = {
            "joxette.inline.threshold-records    | 50000 | joxette.inline.threshold-records",
            "joxette.inline.threshold-mb         | 4     | joxette.inline.threshold-mb",
            "joxette.inline.thresholdRecords     | 1     | joxette.inline.threshold-records",
    })
    void deprecatedInlineKeys_areReported(String key, String value, String reported) {
        var env = new MockEnvironment().withProperty(key, value);

        assertThat(new DeprecatedConfigWarner(env).deprecatedKeysSet()).containsExactly(reported);
    }

    @Test
    void environmentVariable_isReported() {
        var env = new MockEnvironment();
        env.getPropertySources().addFirst(new org.springframework.core.env.SystemEnvironmentPropertySource(
                "systemEnvironment", Map.of("JOXETTE_INLINE_THRESHOLDRECORDS", "8")));

        assertThat(new DeprecatedConfigWarner(env).deprecatedKeysSet())
                .containsExactly("joxette.inline.threshold-records");
    }

    @Test
    void currentKeysOnly_reportNothing() {
        var env = new MockEnvironment()
                .withProperty("joxette.catalog.inlining-row-limit", "2000")
                .withProperty("joxette.compaction.threshold.inlined-flush-rows", "50000");

        assertThat(new DeprecatedConfigWarner(env).deprecatedKeysSet()).isEmpty();
    }

    @Test
    void startup_logsOneWarnPerDeprecatedKey() {
        var env = new MockEnvironment()
                .withProperty("joxette.inline.threshold-mb", "4")
                .withProperty("joxette.inline.threshold-records", "50000");
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        var logger = (Logger) LoggerFactory.getLogger(DeprecatedConfigWarner.class);
        logger.addAppender(appender);
        try {
            new DeprecatedConfigWarner(env).warnOnStartup();

            List<String> warnings = appender.list.stream()
                    .filter(e -> e.getLevel() == Level.WARN)
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
            assertThat(warnings).hasSize(2)
                    .allMatch(m -> m.contains("joxette.catalog.inlining-row-limit"));
            assertThat(String.join("\n", warnings))
                    .contains("'joxette.inline.threshold-mb'", "'joxette.inline.threshold-records'");
        } finally {
            logger.detachAppender(appender);
        }
    }
}
