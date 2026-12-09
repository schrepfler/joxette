package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.StampRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class StampRegistryLoaderMatcherNamesTest {

    @Test
    void loadsTheCurrentNameOfEveryNamedMatcher_byId() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            ConfigRepository config = new ConfigRepository(conn, new JoxetteProperties());
            config.upsertTopic("feed", "both", false);
            config.upsertEntityType("order", 16);
            config.upsertSource("order", "feed", "both", List.of(
                    new MatcherConfig("orderCreated", IdSource.VALUE, "$.orderId"),
                    new MatcherConfig(null, IdSource.VALUE, "$.order.id")));
            List<MatcherConfig> stored = config.listSources("order").getFirst().matchers();

            // the executor doesn't close its base: the duplicate is closed here
            try (Connection base = ((DuckDBConnection) conn).duplicate();
                 StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 1)) {
                StampRegistry.Snapshot s = new StampRegistryLoader(executor).load();

                assertThat(s.matcherNames()).containsExactly(
                        java.util.Map.entry(stored.getFirst().id().longValue(), "orderCreated"));
            }
        }
    }
}
