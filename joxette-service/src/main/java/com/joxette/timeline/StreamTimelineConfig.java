package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.MessageRouter;
import tools.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.sql.Connection;

@Configuration(proxyBeanMethods = false)
public class StreamTimelineConfig {

    @Bean
    public StreamSql streamSql() {
        return new StreamSql();
    }

    @Bean(destroyMethod = "close")
    public StreamQueryExecutor streamQueryExecutor(@Qualifier("streamsDuckDbConnection") Connection base) {
        return new StreamQueryExecutor(base, StreamLimits.QUERY_TIMEOUT, StreamLimits.MAX_CONCURRENT_QUERIES);
    }

    /** One-record lookups (the side panel) get their own small pool, so a busy density view never delays them. */
    @Bean(destroyMethod = "close")
    public StreamQueryExecutor streamLookupExecutor(@Qualifier("streamsDuckDbConnection") Connection base) {
        return new StreamQueryExecutor(base, StreamLimits.QUERY_TIMEOUT, StreamLimits.MAX_CONCURRENT_LOOKUPS);
    }

    @Bean
    public StreamCatalog streamCatalog(@Qualifier("streamQueryExecutor") StreamQueryExecutor executor, StreamSql sql) {
        return new StreamCatalog(executor, sql);
    }

    @Bean
    public EntityAttributor entityAttributor(MessageRouter router) {
        return new EntityAttributor(router);
    }

    @Bean
    public StreamService streamService(StreamCatalog catalog, @Qualifier("streamQueryExecutor") StreamQueryExecutor executor,
                                       StreamSql sql, EntityAttributor attributor,
                                       @Qualifier("streamLookupExecutor") StreamQueryExecutor lookups) {
        return new StreamService(catalog, executor, sql, attributor, lookups);
    }

    @Bean
    public StreamFollowService streamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                                                   EntityAttributor attributor, JoxetteProperties properties,
                                                   ObjectMapper json, BackgroundTaskRegistry tasks) {
        return new StreamFollowService(catalog, bus, hub, attributor, properties, json, tasks);
    }
}
