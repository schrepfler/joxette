package com.joxette.timeline;

import com.joxette.api.error.UpstreamUnavailableException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** The executor beans as Spring makes and closes them. */
class StreamTimelineConfigTest {

    /** Only the beans a test asks for are made: the others need the rest of the service. */
    private static AnnotationConfigApplicationContext context(Connection streams) {
        var context = new AnnotationConfigApplicationContext();
        context.registerBean("streamsDuckDbConnection", Connection.class, () -> streams);
        context.register(StreamTimelineConfig.class);
        context.addBeanFactoryPostProcessor(beans -> {
            for (String name : beans.getBeanDefinitionNames()) {
                BeanDefinition definition = beans.getBeanDefinition(name);
                if (StreamTimelineConfig.class.getSimpleName().equalsIgnoreCase(definition.getFactoryBeanName())) definition.setLazyInit(true);
            }
        });
        context.refresh();
        return context;
    }

    @Test
    void solHintsHaveTwoSlotsOfTheirOwnUntilTheContextCloses() throws Exception {
        SqlQuery one = new SqlQuery("SELECT 1", List.of());
        try (Connection db = DriverManager.getConnection("jdbc:duckdb:"); var context = context(db)) {
            StreamQueryExecutor hints = context.getBean("solHintsQueryExecutor", StreamQueryExecutor.class);
            StreamQueryExecutor timeline = context.getBean("streamQueryExecutor", StreamQueryExecutor.class);
            CountDownLatch release = new CountDownLatch(1);
            List<CompletableFuture<Boolean>> waiting = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                waiting.add(CompletableFuture.supplyAsync(() -> hints.query(one, rs -> {
                    try {
                        return release.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        return false;
                    }
                }), Thread::startVirtualThread));
            }
            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(hints.activeQueries()).isEqualTo(2);
                assertThat(hints.queuedQueries()).isEqualTo(1);
            });
            assertThat(timeline.<Boolean>query(one, rs -> rs.next())).isTrue();
            release.countDown();
            assertThat(waiting).allSatisfy(w -> assertThat(w.get(5, TimeUnit.SECONDS)).isTrue());

            context.close();
            assertThatThrownBy(() -> hints.query(one, rs -> null))
                    .isInstanceOf(UpstreamUnavailableException.class).hasMessageContaining("closed");
        }
    }
}
