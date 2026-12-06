package com.joxette.timeline;

import com.joxette.replay.MessageRouter;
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

    @Bean
    public StreamCatalog streamCatalog(StreamQueryExecutor executor, StreamSql sql) {
        return new StreamCatalog(executor, sql);
    }

    @Bean
    public EntityAttributor entityAttributor(MessageRouter router) {
        return new EntityAttributor(router);
    }

    @Bean
    public StreamService streamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql,
                                       EntityAttributor attributor) {
        return new StreamService(catalog, executor, sql, attributor);
    }
}
