package com.joxette.compaction;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The compaction cron has exactly one owner, {@link CompactionSingletonActor}'s timer. A Spring
 * {@code @Scheduled} method on the same cron would run a second, synchronous compaction on the
 * shared single-thread task scheduler, and in pekko-management mode on every node, bypassing the
 * singleton.
 */
class CompactionCronOwnershipTest {

    @Test
    void noSpringScheduledMethodRunsOnTheCompactionCron() throws Exception {
        var scanner = new ClassPathScanningCandidateComponentProvider(false);
        scanner.addIncludeFilter(new AnnotationTypeFilter(Component.class));
        List<String> offenders = new ArrayList<>();
        for (BeanDefinition bd : scanner.findCandidateComponents("com.joxette")) {
            for (Method m : Class.forName(bd.getBeanClassName()).getDeclaredMethods()) {
                Scheduled s = m.getAnnotation(Scheduled.class);
                if (s != null && s.cron().contains("joxette.compaction.schedule")) {
                    offenders.add(bd.getBeanClassName() + "#" + m.getName());
                }
            }
        }
        assertThat(offenders).isEmpty();
    }
}
