package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class StampRegistryLoaderTest {

    @Test
    void loadsStampsNewestFirst_currentFields_andVariantTables() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            IndexedFieldConfig status = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
            IndexConfigRepository repo = new IndexConfigRepository(conn, new JoxetteProperties());
            TopicIndexPlan v1 = TopicIndexPlan.build("feed", List.of(), List.of(status));
            repo.registerStamp(v1.stamp(), "feed", v1.canonicalConfig());
            repo.replaceFields("feed", List.of(status));
            DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
            DuckDBTestSupport.createGeneralCassetteTable(conn, "plain");
            DuckDBTestSupport.variantMetadata(conn, "lake.main.general_feed");

            try (Connection base = ((DuckDBConnection) conn).duplicate();
                 StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 1)) {
                StampRegistry.Snapshot s = new StampRegistryLoader(executor).load();

                assertThat(s.stampsByTopic().get("feed")).containsExactly(v1.stamp());
                assertThat(s.byStamp().get(v1.stamp()).fields()).containsExactly(status);
                assertThat(s.currentFields().get("feed")).containsExactly(status);
                assertThat(s.variantTables()).contains("general_feed").doesNotContain("general_plain");
            }
        }
    }

    @Test
    void snapshotListsTablesWithIxStamp() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            DuckDBTestSupport.createGeneralCassetteTable(conn, "stamped");
            DuckDBTestSupport.createGeneralCassetteTable(conn, "bare");
            try (java.sql.Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE lake.main.general_stamped ADD COLUMN IF NOT EXISTS ix_stamp VARCHAR");
                st.execute("ALTER TABLE lake.main.general_bare DROP COLUMN IF EXISTS ix_stamp");
            }

            try (Connection base = ((DuckDBConnection) conn).duplicate();
                 StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 1)) {
                StampRegistry.Snapshot s = new StampRegistryLoader(executor).load();

                assertThat(s.ixStampTables()).containsExactly("general_stamped");
            }
        }
    }

    @Test
    void ordersStampsNewestFirst_andSkipsACorruptStampRow_whichThenCountsAsUnknown() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            IndexedFieldConfig status = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
            TopicIndexPlan v1 = TopicIndexPlan.build("feed", List.of(), List.of(status));
            TopicIndexPlan v2 = TopicIndexPlan.build("feed", List.of(), List.of());
            try (java.sql.Statement st = conn.createStatement()) {
                st.execute("INSERT INTO metadata_index_stamps (stamp, topic, config, first_used_at) VALUES ('" + v1.stamp() + "', 'feed', '"
                        + v1.canonicalConfig() + "', TIMESTAMPTZ '2026-12-01 00:00:00+00')");
                st.execute("INSERT INTO metadata_index_stamps (stamp, topic, config, first_used_at) VALUES ('" + v2.stamp() + "', 'feed', '"
                        + v2.canonicalConfig() + "', TIMESTAMPTZ '2026-12-02 00:00:00+00')");
                st.execute("INSERT INTO metadata_index_stamps (stamp, topic, config, first_used_at) VALUES ('00000000000000cc', 'feed',"
                        + " '{\"algo\":1,\"topic\":\"feed\",\"fields\":[{\"name\":\"x\",\"source\":\"value\",\"type\":\"weird\"}]}',"
                        + " TIMESTAMPTZ '2026-12-03 00:00:00+00')");
            }

            try (Connection base = ((DuckDBConnection) conn).duplicate();
                 StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 1)) {
                StampRegistry.Snapshot s = new StampRegistryLoader(executor).load();

                assertThat(s.stampsByTopic().get("feed")).containsExactly(v2.stamp(), v1.stamp());
                assertThat(s.byStamp()).doesNotContainKey("00000000000000cc");
                assertThat(s.variantTables()).isEmpty();
            }
        }
    }
}
