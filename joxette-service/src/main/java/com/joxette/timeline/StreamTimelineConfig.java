package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.StampRegistry;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.MessageRouter;
import tools.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.sql.Connection;
import java.time.Duration;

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

    /**
     * The SOL editor's field hints ({@code SolHintsService}): their own two slots, since one request may read thousands
     * of files, so slow ones never take the timeline's. The service's 10 s deadline includes the queue wait.
     */
    @Bean(destroyMethod = "close")
    public StreamQueryExecutor solHintsQueryExecutor(@Qualifier("streamsDuckDbConnection") Connection base) {
        return new StreamQueryExecutor(base, StreamLimits.QUERY_TIMEOUT, 2);
    }

    /**
     * SOL sequence loads ({@code StreamSequenceLoader}'s batched pages): their own two slots and a 30 s budget (queue
     * wait included, {@code 503} past it), so a preview never takes the timeline's slots or the shared connection.
     */
    @Bean(destroyMethod = "close")
    public StreamQueryExecutor solQueryExecutor(@Qualifier("streamsDuckDbConnection") Connection base) {
        return new StreamQueryExecutor(base, Duration.ofSeconds(30), 2);
    }

    /**
     * A stream replay's per-entity SOL loads ({@code StreamSequenceLoader#load}): their own two slots, so previews on
     * {@code solQueryExecutor} can't delay a running replay's sends; each load has the replay's 5 min budget.
     */
    @Bean(destroyMethod = "close")
    public StreamQueryExecutor solReplayQueryExecutor(@Qualifier("streamsDuckDbConnection") Connection base) {
        return new StreamQueryExecutor(base, com.joxette.streams.StreamSequenceLoader.REPLAY_LOAD_BUDGET, 2);
    }

    /** Timeline reads the browser can cancel by request id. */
    @Bean
    public TimelineRequests timelineRequests() {
        return new TimelineRequests();
    }

    @Bean
    public StreamCatalog streamCatalog(@Qualifier("streamQueryExecutor") StreamQueryExecutor executor, StreamSql sql) {
        return new StreamCatalog(executor, sql);
    }

    @Bean
    public EntityAttributor entityAttributor(MessageRouter router) {
        return new EntityAttributor(router);
    }

    /**
     * Readers' cache of the stamp registry (spec 7.3), loaded on the timeline's duplicate connections. Refreshed on its
     * TTL and after every local router reload.
     */
    @Bean
    public StampRegistry stampRegistry(@Qualifier("streamQueryExecutor") StreamQueryExecutor executor, MessageRouter router) {
        StampRegistry registry = new StampRegistry(new StampRegistryLoader(executor));
        router.addReloadListener(registry::invalidate);
        return registry;
    }

    /**
     * Each request's metadata index read, while {@code joxette.index.enabled} and {@code joxette.index.read-enabled} are
     * both on (read per request); attribution compares stamps with the live router's types.
     */
    @Bean
    public IndexReadResolver indexReadResolver(StampRegistry stampRegistry, JoxetteProperties properties, MessageRouter router) {
        return IndexReadResolver.fromProperties(stampRegistry, properties.getIndex(), router::routedEntityTypes, router::currentStamp);
    }

    @Bean
    public StreamService streamService(StreamCatalog catalog, @Qualifier("streamQueryExecutor") StreamQueryExecutor executor,
                                       StreamSql sql, EntityAttributor attributor,
                                       @Qualifier("streamLookupExecutor") StreamQueryExecutor lookups,
                                       IndexReadResolver indexReads) {
        return new StreamService(catalog, executor, sql, attributor, lookups, indexReads);
    }

    @Bean
    public StreamFollowService streamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                                                   EntityAttributor attributor, JoxetteProperties properties,
                                                   ObjectMapper json, BackgroundTaskRegistry tasks,
                                                   IndexReadResolver indexReads) {
        return new StreamFollowService(catalog, bus, hub, attributor, properties, json, tasks, indexReads);
    }
}
