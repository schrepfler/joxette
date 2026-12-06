package com.joxette.timeline;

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
}
