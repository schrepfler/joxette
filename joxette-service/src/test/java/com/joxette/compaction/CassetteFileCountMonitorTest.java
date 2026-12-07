package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link CassetteFileCountMonitor} against a real file-backed DuckLake catalog (local data path).
 * Layout used throughout: {@code entity_fixture} with 12 live files and 0 inlined rows,
 * {@code general_orders_events} with 3 live files and 40 inlined rows.
 */
class CassetteFileCountMonitorTest {

    @TempDir
    Path dir;

    private Connection lake;
    private Connection config;
    private SimpleMeterRegistry registry;
    private JoxetteProperties props;
    private final List<List<String>> triggered = new ArrayList<>();
    private final Deque<ThresholdCompactionTrigger.Outcome> outcomes = new ArrayDeque<>();
    private CassetteFileCountMonitor monitor;

    @BeforeEach
    void setUp() throws SQLException {
        lake = DuckDBTestSupport.newDuckLakeConnection(dir);
        exec(lake, "CALL lake.set_option('data_inlining_row_limit', 1000)");
        exec(lake, "CREATE TABLE lake.main.entity_fixture (recorded_at TIMESTAMPTZ, entity_id VARCHAR, "
                + "bucket INTEGER, topic VARCHAR, kafka_offset BIGINT, kafka_partition INTEGER, "
                + "kafka_timestamp TIMESTAMPTZ)");
        exec(lake, "ALTER TABLE lake.main.entity_fixture SET PARTITIONED BY (bucket, epoch_month(recorded_at))");
        exec(lake, "CREATE TABLE lake.main.general_orders_events (recorded_at TIMESTAMPTZ, kafka_offset BIGINT, "
                + "kafka_partition INTEGER, kafka_timestamp TIMESTAMPTZ)");
        exec(lake, "ALTER TABLE lake.main.general_orders_events SET PARTITIONED BY (epoch_day(recorded_at))");
        exec(lake, "CALL lake.set_option('data_inlining_row_limit', 0)");
        exec(lake, entityInsert(12));                       // 12 buckets -> 12 files
        for (int i = 0; i < 3; i++) exec(lake, generalInsert(1)); // 3 files
        exec(lake, "CALL lake.set_option('data_inlining_row_limit', 1000)");
        exec(lake, generalInsert(40));                      // inlined

        config = DuckDBTestSupport.newConnection();
        exec(config, "INSERT INTO topic_configs (topic, mode) VALUES ('orders.events', 'both')");

        registry = new SimpleMeterRegistry();
        props = new JoxetteProperties();
        props.getCompaction().getEntity().setMaxFiles(1_000);
        props.getCompaction().getGeneral().setMaxFiles(1_000);
        props.getCompaction().getThreshold().setInlinedFlushRows(1_000);
        monitor = new CassetteFileCountMonitor(lake, props, new ConfigRepository(config, props),
                new JoxetteMetrics(registry), targets -> {
                    triggered.add(targets);
                    return outcomes.isEmpty() ? ThresholdCompactionTrigger.Outcome.ACCEPTED : outcomes.poll();
                });
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (lake != null) lake.close();
        if (config != null) config.close();
    }

    @ParameterizedTest(name = "entity max={0}, general max={1}, inlined max={2} -> {3}")
    @CsvSource(delimiter = '|', value = {
            "1000 | 1000 | 1000 | ",                                       // all under
            "11   | 1000 | 1000 | fixture",                                // 12 > 11
            "12   | 1000 | 1000 | ",                                       // not strictly over
            "1000 | 2    | 1000 | general:orders.events",                  // 3 > 2
            "1000 | 1000 | 39   | flush:general:orders.events",            // 40 inlined > 39: flush only
            "1000 | 2    | 39   | general:orders.events",                  // over both: flush + merge
            "11   | 2    | 1000 | fixture,general:orders.events",
            "0    | 0    | 0    | ",                                       // 0 = trigger off
    })
    void check_triggersExactlyTheTablesOverAThreshold(int entityMax, int generalMax, long inlinedMax,
                                                      String expected) {
        props.getCompaction().getEntity().setMaxFiles(entityMax);
        props.getCompaction().getGeneral().setMaxFiles(generalMax);
        props.getCompaction().getThreshold().setInlinedFlushRows(inlinedMax);

        List<String> requested = monitor.check();

        List<String> want = expected == null ? List.of() : Arrays.asList(expected.split(","));
        assertThat(requested).containsExactlyInAnyOrderElementsOf(want);
        if (want.isEmpty()) {
            assertThat(triggered).isEmpty();
        } else {
            assertThat(triggered).hasSize(1);
            assertThat(triggered.getFirst()).containsExactlyInAnyOrderElementsOf(want);
        }
    }

    @Test
    void check_whenARunIsInProgress_retriesOnTheNextCheck() {
        props.getCompaction().getEntity().setMaxFiles(11);
        outcomes.add(ThresholdCompactionTrigger.Outcome.BUSY);

        assertThat(monitor.check()).as("busy: nothing started").isEmpty();
        assertThat(monitor.check()).containsExactly("fixture");
        assertThat(triggered).containsExactly(List.of("fixture"), List.of("fixture"));
    }

    @Test
    void check_backsOffATableThatAMergeDidNotShrink_untilItGrows() throws SQLException {
        props.getCompaction().getEntity().setMaxFiles(11);
        props.getCompaction().getThreshold().setRetriggerGrowthFiles(3);

        assertThat(monitor.check()).containsExactly("fixture");     // requested at 12 files
        assertThat(monitor.check()).as("no progress: backed off").isEmpty();
        exec(lake, "CALL lake.set_option('data_inlining_row_limit', 0)");
        exec(lake, entityInsert(14));                               // buckets 0..13 -> 14 more files = 26
        assertThat(monitor.check()).as("grew by >= 3").containsExactly("fixture");
        assertThat(triggered).hasSize(2);
    }

    @Test
    void check_aMergeThatMadeProgress_isRetriggeredWhileStillOverTheLimit() throws SQLException {
        props.getCompaction().getEntity().setMaxFiles(5);
        props.getCompaction().getThreshold().setRetriggerGrowthFiles(1_000);
        assertThat(monitor.check()).containsExactly("fixture");     // requested at 12 files

        // Stand-in for a merge that made progress: whole files retired, 12 -> 8 live files.
        exec(lake, "DELETE FROM lake.main.entity_fixture WHERE bucket >= 8");
        assertThat(monitor.check()).as("8 < 12: progress, still over 5").containsExactly("fixture");
    }

    @Test
    void check_backedOffTableIsStillFlushedWhenItsInlinedRowsAreOver() {
        props.getCompaction().getGeneral().setMaxFiles(2);
        props.getCompaction().getThreshold().setRetriggerGrowthFiles(1_000);
        assertThat(monitor.check()).containsExactly("general:orders.events");

        props.getCompaction().getThreshold().setInlinedFlushRows(39);

        assertThat(monitor.check()).containsExactly("flush:general:orders.events");
    }

    @Test
    void check_publishesLiveFileGauges_taggedByEntityTypeOrTopicOnly() {
        monitor.check();

        Gauge entity = registry.find("joxette.cassette.data.files")
                .tags("table_type", "entity", "entity_type", "fixture").gauge();
        Gauge general = registry.find("joxette.cassette.data.files")
                .tags("table_type", "general", "topic", "orders.events").gauge();
        assertThat(entity).isNotNull();
        assertThat(general).isNotNull();
        assertThat(entity.value()).isEqualTo(12.0);
        assertThat(general.value()).isEqualTo(3.0);
        assertThat(registry.find("joxette.cassette.data.files").gauges())
                .allSatisfy(g -> assertThat(g.getId().getTags())
                        .extracting(t -> t.getKey())
                        .containsAnyOf("entity_type", "topic")
                        .doesNotContain("entity_id", "table", "file"));
    }

    @Test
    void check_gaugeFollowsTheCatalog() throws SQLException {
        monitor.check();
        exec(lake, "CALL ducklake_flush_inlined_data('lake')"); // 40 inlined rows -> 1 more general file

        monitor.check();

        assertThat(registry.get("joxette.cassette.data.files").tag("topic", "orders.events").gauge().value())
                .isEqualTo(4.0);
    }

    @Test
    void check_disabled_doesNothing() {
        props.getCompaction().getThreshold().setEnabled(false);
        props.getCompaction().getEntity().setMaxFiles(1);

        assertThat(monitor.check()).isEmpty();
        assertThat(triggered).isEmpty();
        assertThat(registry.find("joxette.cassette.data.files").gauges()).isEmpty();
    }

    @Test
    void catalogStats_readsFilesAndInlinedRows() {
        assertThat(CassetteCatalogStats.read(lake))
                .containsEntry("entity_fixture", new CassetteCatalogStats.TableStats(12, 0))
                .containsEntry("general_orders_events", new CassetteCatalogStats.TableStats(3, 40));
    }

    @Test
    void catalogStats_onAConnectionWithoutDuckLake_isEmpty() {
        assertThat(CassetteCatalogStats.read(config)).isEmpty();
    }

    // -------------------------------------------------------------------------

    private static String entityInsert(int rows) {
        return "INSERT INTO lake.main.entity_fixture (recorded_at, entity_id, bucket, topic, kafka_offset, "
                + "kafka_partition, kafka_timestamp) SELECT now(), 'e' || i, i, 'feed', i, 0, now() "
                + "FROM range(" + rows + ") t(i)";
    }

    private static String generalInsert(int rows) {
        return "INSERT INTO lake.main.general_orders_events (recorded_at, kafka_offset, kafka_partition, "
                + "kafka_timestamp) SELECT now(), i, 0, now() FROM range(" + rows + ") t(i)";
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
