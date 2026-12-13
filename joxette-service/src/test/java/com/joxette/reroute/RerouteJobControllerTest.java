package com.joxette.reroute;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.cluster.CompactionNodeAvailability;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.erasure.ErasureLedgerKeys;
import com.joxette.index.IndexConfigRepository;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RerouteJobControllerTest {

    static final Instant INSTALLED = Instant.parse("2026-01-01T00:00:00Z");
    static final String WINDOW = "\"from\":\"2026-12-01T00:00:00Z\",\"to\":\"2026-12-02T00:00:00Z\"";

    @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir;
    Connection conn;
    Connection lake;
    JoxetteProperties props;
    ConfigRepository config;
    IndexConfigRepository index;
    MessageRouter router;
    RerouteJobRepository jobs;
    ErasureLedger ledger;
    ErasureLedgerKeys keys;
    CompactionNodeAvailability availability;
    RerouteRunner runner;
    com.joxette.timeline.StreamService streams;
    RerouteJobRepository jobsForService;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        lake = DuckDBTestSupport.newDuckLakeConnection(dir);
        props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        index = new IndexConfigRepository(conn, props);
        jobs = new RerouteJobRepository(conn);
        config.upsertTopic("feed.v1", "both", false);
        config.upsertTopic("plain", "general", false);
        config.upsertTopic("eo", "entity_only", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed.v1", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        ledger = mock(ErasureLedger.class);
        keys = mock(ErasureLedgerKeys.class);
        when(ledger.keys()).thenReturn(keys);
        when(keys.configured()).thenReturn(true);
        when(ledger.unknownKeyIds()).thenReturn(Set.of());
        when(ledger.installedAt()).thenReturn(Optional.of(INSTALLED));
        availability = mock(CompactionNodeAvailability.class);
        runner = mock(RerouteRunner.class);
        streams = mock(com.joxette.timeline.StreamService.class);
        when(streams.range(org.mockito.ArgumentMatchers.any())).thenReturn(new com.joxette.timeline.StreamRange(INSTALLED.minusSeconds(86400), null));
        jobsForService = jobs;
        RerouteJobService service = new RerouteJobService(jobsForService, config, index, router, ledger, availability, props, runner, streams, new RerouteEstimator(lake));
        mvc = MockMvcBuilders.standaloneSetup(new RerouteJobController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        lake.close();
        conn.close();
    }

    ResultActions submit(String json) throws Exception {
        return mvc.perform(post("/reroute-jobs").contentType(MediaType.APPLICATION_JSON).content(json));
    }

    record Rejection(String name, String body, String setup, int status, String errorCode, String reason, String field) {
        @Override public String toString() { return name; }
    }

    static Stream<Arguments> rejections() {
        String ok = "\"topic\":\"feed.v1\",\"scope\":[\"index\"]," + WINDOW;
        return Stream.of(
                new Rejection("wholeTopic with from", "{\"topic\":\"feed.v1\",\"wholeTopic\":true,\"from\":\"2026-12-01T00:00:00Z\"}",
                        null, 400, "ERR_VALIDATION", null, "from"),
                new Rejection("wholeTopic with scope", "{\"topic\":\"feed.v1\",\"wholeTopic\":true,\"scope\":[\"index\"]}",
                        null, 400, "ERR_VALIDATION", null, "scope"),
                new Rejection("inverted window", "{\"topic\":\"feed.v1\",\"scope\":[\"index\"],\"from\":\"2026-12-02T00:00:00Z\",\"to\":\"2026-12-01T00:00:00Z\"}",
                        null, 400, "ERR_VALIDATION", null, "to"),
                new Rejection("window over max-window", "{\"topic\":\"feed.v1\",\"scope\":[\"index\"],\"from\":\"2026-01-01T00:00:00Z\",\"to\":\"2026-12-01T00:00:00Z\",\"confirmPreLedgerErasures\":true}",
                        null, 400, "ERR_VALIDATION", null, "to"),
                new Rejection("unknown topic", "{\"topic\":\"nope\",\"scope\":[\"index\"]," + WINDOW + "}",
                        null, 400, "ERR_VALIDATION", null, "topic"),
                new Rejection("index without rules or fields", "{\"topic\":\"plain\",\"scope\":[\"index\"]," + WINDOW + "}",
                        null, 400, "ERR_VALIDATION", null, "scope"),
                new Rejection("sourceTypes on a both topic", "{" + ok + ",\"sourceTypes\":[\"fixture\"]}",
                        null, 400, "ERR_VALIDATION", null, "sourceTypes"),
                new Rejection("window before installed_at", "{\"topic\":\"feed.v1\",\"scope\":[\"index\"],\"from\":\"2025-12-01T00:00:00Z\",\"to\":\"2025-12-02T00:00:00Z\"}",
                        null, 400, "ERR_VALIDATION", null, "confirmPreLedgerErasures"),
                new Rejection("wholeTopic without confirmation", "{\"topic\":\"feed.v1\",\"wholeTopic\":true}",
                        null, 400, "ERR_VALIDATION", null, "confirmPreLedgerErasures"),
                new Rejection("shared catalog", "{" + ok + "}", "catalog", 409, "ERR_CONFLICT", "multi-process-catalog", null),
                new Rejection("ledger key unset", "{" + ok + "}", "keyUnset", 409, "ERR_CONFLICT", "erasure-ledger-key-unset", null),
                new Rejection("ledger key missing", "{" + ok + "}", "keyMissing", 409, "ERR_CONFLICT", "erasure-ledger-key-missing", null),
                new Rejection("active job", "{" + ok + "}", "activeJob", 409, "ERR_CONFLICT", "active-job", null),
                new Rejection("stale rulesVersion", "{" + ok + ",\"expected\":{\"rulesVersion\":\"stale\"}}",
                        null, 412, "ERR_PRECONDITION_FAILED", null, null),
                new Rejection("stale matchers version", "{" + ok + ",\"expected\":{\"matchersVersions\":{\"fixture\":\"stale\"}}}",
                        null, 412, "ERR_PRECONDITION_FAILED", null, null),
                new Rejection("stale fieldsVersion", "{" + ok + ",\"expected\":{\"fieldsVersion\":\"stale\"}}",
                        null, 412, "ERR_PRECONDITION_FAILED", null, null),
                new Rejection("no compaction role", "{" + ok + "}", "noRole", 503, "ERR_UPSTREAM_UNAVAILABLE", null, null)
        ).map(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("rejections")
    void rejects(Rejection r) throws Exception {
        switch (r.setup() == null ? "" : r.setup()) {
            case "catalog" -> props.getCatalog().setPath("postgresql://pg:5432/cat");
            case "keyUnset" -> when(keys.configured()).thenReturn(false);
            case "keyMissing" -> when(ledger.unknownKeyIds()).thenReturn(Set.of("k0"));
            case "noRole" -> doThrow(new UpstreamUnavailableException("no compaction role")).when(availability).requireAvailableForTrigger();
            case "activeJob" -> jobs.insert(job("j-active", RerouteStatus.RUNNING));
            default -> { }
        }
        ResultActions res = submit(r.body()).andExpect(status().is(r.status())).andExpect(jsonPath("$.errorCode").value(r.errorCode()));
        if (r.reason() != null) res.andExpect(jsonPath("$.reason").value(r.reason()));
        if (r.field() != null) res.andExpect(jsonPath("$.errors[0].field").value(r.field()));
        if (r.setup() != null && r.setup().equals("activeJob")) res.andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("j-active")));
        verify(runner, never()).start(anyString());
    }

    @Test
    void acceptsWholeTopic() throws Exception {
        submit("{\"topic\":\"feed.v1\",\"wholeTopic\":true,\"confirmPreLedgerErasures\":true}")
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.wholeTopic").value(true))
                .andExpect(jsonPath("$.scope", org.hamcrest.Matchers.containsInAnyOrder("index", "messageTypes")))
                .andExpect(jsonPath("$.pinned").doesNotExist());
        RerouteJob stored = jobs.activeFor("feed.v1").orElseThrow();
        assertThat(stored.status()).isEqualTo(RerouteStatus.PENDING);
        assertThat(stored.pinnedJson()).isNull();
        verify(runner).start(stored.id());
    }

    @Test
    void acceptsWindowWithCurrentExpectedVersions() throws Exception {
        String matchers = com.joxette.management.RuleListVersion.entityMatchers(config.listMatchers("fixture", "feed.v1"));
        submit("{\"topic\":\"feed.v1\",\"scope\":[\"index\"]," + WINDOW + ",\"expected\":{\"matchersVersions\":{\"fixture\":\""
                + matchers + "\"}}}")
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.scope[0]").value("index"));
    }

    // ------------------------------------------------------------------ estimate

    void createTables() throws Exception {
        try (java.sql.Statement st = lake.createStatement()) {
            st.execute(com.joxette.db.SchemaManager.generalCassetteDdl("lake", "general_feed_v1", "VARIANT"));
            st.execute(com.joxette.db.SchemaManager.entityCassetteDdl("lake", "entity_fixture", "VARIANT"));
            st.execute(com.joxette.db.SchemaManager.entityCassetteDdl("lake", "entity_extra", "VARIANT"));
        }
    }

    void general(String ts, int partition, long offset) throws Exception {
        try (java.sql.Statement st = lake.createStatement()) {
            st.execute("INSERT INTO lake.main.general_feed_v1 (recorded_at, kafka_offset, kafka_partition, kafka_timestamp,"
                    + " kafka_key, kafka_value, headers, message_type) VALUES (now(), " + offset + ", " + partition
                    + ", TIMESTAMPTZ '" + ts + "', NULL, NULL, [], NULL)");
        }
    }

    void entityRow(String table, String topic, String ts, int partition, long offset) throws Exception {
        try (java.sql.Statement st = lake.createStatement()) {
            st.execute("INSERT INTO lake.main." + table + " (recorded_at, entity_id, bucket, message_type, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, kafka_key, kafka_value, headers) VALUES (now(), 'e', 0, NULL, '"
                    + topic + "', " + offset + ", " + partition + ", TIMESTAMPTZ '" + ts + "', NULL, NULL, [])");
        }
    }

    ResultActions estimate(String query) throws Exception {
        return mvc.perform(get("/reroute-jobs/estimate?" + query));
    }

    @Test
    void estimateCountsTheWindowOfAGeneralTopic() throws Exception {
        createTables();
        general("2026-11-30 23:59:59+00", 0, 1);
        general("2026-12-01 00:00:00+00", 0, 2);     // from is inclusive
        general("2026-12-01 12:00:00+00", 1, 3);
        general("2026-12-01 12:00:00+00", 1, 3);     // an at-least-once duplicate counts (plain count, an estimate)
        general("2026-12-02 00:00:00+00", 0, 4);     // to is exclusive
        estimate("topic=feed.v1&from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z").andExpect(status().isOk())
                .andExpect(jsonPath("$.messages").value(3)).andExpect(jsonPath("$.estimatedSeconds").value(1))
                .andExpect(jsonPath("$.messagesPerHour").value(350000));
        estimate("topic=feed.v1&wholeTopic=true").andExpect(jsonPath("$.messages").value(5));
        estimate("topic=feed.v1&from=2027-01-01T00:00:00Z&to=2027-01-02T00:00:00Z")
                .andExpect(jsonPath("$.messages").value(0)).andExpect(jsonPath("$.estimatedSeconds").value(0));
    }

    @Test
    void estimateSecondsRoundUpAtTheConfiguredRate() throws Exception {
        createTables();
        props.getReroute().setEstimateMessagesPerHour(2);
        for (int i = 0; i < 3; i++) general("2026-12-01 10:00:00+00", 0, i);
        estimate("topic=feed.v1&wholeTopic=true").andExpect(jsonPath("$.messages").value(3))
                .andExpect(jsonPath("$.estimatedSeconds").value(5400)).andExpect(jsonPath("$.messagesPerHour").value(2));
    }

    @Test
    void estimateOfAnEntityOnlyTopicCountsRoutedAndSourceTypeTablesOfTheTopic() throws Exception {
        createTables();
        config.upsertEntityType("extra", 16);
        config.upsertSource("fixture", "eo", "entity_only", List.of(new MatcherConfig(null, IdSource.VALUE, "$.id")));
        entityRow("entity_fixture", "eo", "2026-12-01 10:00:00+00", 0, 1);
        entityRow("entity_fixture", "other", "2026-12-01 10:00:00+00", 0, 2);   // another topic's row
        entityRow("entity_extra", "eo", "2026-12-01 10:00:00+00", 0, 3);
        entityRow("entity_extra", "eo", "2026-12-01 10:00:00+00", 0, 1);        // same position as the first: one position
        estimate("topic=eo&wholeTopic=true").andExpect(jsonPath("$.messages").value(1));
        estimate("topic=eo&wholeTopic=true&sourceTypes=extra").andExpect(jsonPath("$.messages").value(2));
    }

    @Test
    void estimateOverTheDeadlineIs503() throws Exception {
        createTables();
        RerouteEstimator slow = new RerouteEstimator(lake, java.time.Duration.ofNanos(1));
        RerouteJobService svc = new RerouteJobService(jobs, config, index, router, ledger, availability, props, runner, streams, slow);
        MockMvc m = MockMvcBuilders.standaloneSetup(new RerouteJobController(svc)).setControllerAdvice(new GlobalExceptionHandler()).build();
        try {
            m.perform(get("/reroute-jobs/estimate?topic=feed.v1&wholeTopic=true")).andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"));
        } finally {
            slow.close();
        }
    }

    @Test
    void estimateOverMissingTablesIsZero() throws Exception {
        estimate("topic=feed.v1&wholeTopic=true").andExpect(status().isOk()).andExpect(jsonPath("$.messages").value(0));
        estimate("topic=eo&wholeTopic=true&sourceTypes=nothing").andExpect(status().isOk())
                .andExpect(jsonPath("$.messages").value(0));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource(delimiter = '|', value = {
            "topic=nope&wholeTopic=true|topic",
            "topic=feed.v1|from",
            "topic=feed.v1&from=2026-12-01T00:00:00Z|to",
            "topic=feed.v1&from=2026-12-02T00:00:00Z&to=2026-12-01T00:00:00Z|to",
            "topic=feed.v1&from=2026-01-01T00:00:00Z&to=2026-12-01T00:00:00Z|to",
            "topic=feed.v1&wholeTopic=true&from=2026-12-01T00:00:00Z|from",
            "topic=feed.v1&wholeTopic=true&sourceTypes=fixture|sourceTypes"})
    void estimateRejectsAnInvalidWindowOrTopic(String query, String field) throws Exception {
        estimate(query).andExpect(status().isBadRequest()).andExpect(jsonPath("$.errors[0].field").value(field));
    }

    RerouteJob job(String id, RerouteStatus status) {
        return new RerouteJob(id, "feed.v1", INSTALLED, INSTALLED.plusSeconds(60), false, Set.of("index"), List.of(), status,
                null, INSTALLED, null, null, null, RerouteProgress.initial(), RerouteCounts.zero(), false, false, false, false, null);
    }

    @ParameterizedTest
    @EnumSource(value = RerouteStatus.class, names = {"PENDING", "WAITING_CONFIG", "INTERRUPTED"})
    void cancelPendingIsImmediate(RerouteStatus status) throws Exception {
        jobs.insert(job("j1", status));
        mvc.perform(delete("/reroute-jobs/j1")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED")).andExpect(jsonPath("$.cancelRequested").value(true));
        assertThat(jobs.find("j1").orElseThrow().status()).isEqualTo(RerouteStatus.CANCELLED);
    }

    @ParameterizedTest
    @EnumSource(value = RerouteStatus.class, names = {"RUNNING", "WAITING_LOCK", "WAITING_SINK", "REBUILDING_KNOWN_ENTITIES"})
    void cancelRunningBecomesCancelling(RerouteStatus running) throws Exception {
        jobs.insert(job("j1", running));
        mvc.perform(delete("/reroute-jobs/j1")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLING")).andExpect(jsonPath("$.cancelRequested").value(true));
    }

    @ParameterizedTest
    @EnumSource(value = RerouteStatus.class, names = {"CANCELLED", "SUCCEEDED", "FAILED", "SUPERSEDED"})
    void cancelTerminalIsConflict(RerouteStatus status) throws Exception {
        jobs.insert(job("j1", status));
        mvc.perform(delete("/reroute-jobs/j1")).andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("ERR_CONFLICT"));
    }

    @ParameterizedTest
    @EnumSource(RerouteStatus.class)
    void resumeOnlyInterrupted(RerouteStatus status) throws Exception {
        jobs.insert(job("j1", status));
        if (status == RerouteStatus.INTERRUPTED) {
            mvc.perform(post("/reroute-jobs/j1/resume")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("PENDING"));
            verify(runner).start("j1");
        } else {
            mvc.perform(post("/reroute-jobs/j1/resume")).andExpect(status().isConflict())
                    .andExpect(jsonPath("$.reason").value("not-interrupted"));
            verify(runner, never()).start(anyString());
        }
    }

    @Test
    void resumeRefusedWhenPinnedRulesChanged() throws Exception {
        String pin = PinnedRules.capture(router, "feed.v1").toJson();
        config.replaceMatchers("fixture", "feed.v1", List.of(new MatcherConfig(null, IdSource.VALUE, "$.other")));
        router.reload();
        RerouteJob j = job("j1", RerouteStatus.INTERRUPTED);
        jobs.insert(new RerouteJob(j.id(), j.topic(), j.from(), j.to(), false, j.scope(), j.sourceTypes(), j.status(), null,
                j.createdAt(), null, null, pin, j.progress(), j.counts(), false, false, false, false, null));
        mvc.perform(post("/reroute-jobs/j1/resume")).andExpect(status().isConflict())
                .andExpect(jsonPath("$.reason").value("superseded-rules"));
        assertThat(jobs.find("j1").orElseThrow().status()).isEqualTo(RerouteStatus.INTERRUPTED);
    }

    @Test
    void listsNewestFirstWithDefaultLimitAndGetsOne() throws Exception {
        jobs.insert(job("a", RerouteStatus.SUCCEEDED));
        mvc.perform(get("/reroute-jobs").param("topic", "feed.v1")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value("a"));
        mvc.perform(get("/reroute-jobs/a")).andExpect(status().isOk()).andExpect(jsonPath("$.topic").value("feed.v1"));
        mvc.perform(get("/reroute-jobs/missing")).andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"2026-06-01T00:00:00Z,202", "2025-06-01T00:00:00Z,400", ",202"})
    void wholeTopicNeedsConfirmationOnlyForRowsOlderThanTheLedger(String oldest, int expected) throws Exception {
        when(streams.range(org.mockito.ArgumentMatchers.any()))
                .thenReturn(new com.joxette.timeline.StreamRange(oldest == null ? null : Instant.parse(oldest), null));
        ResultActions res = submit("{\"topic\":\"feed.v1\",\"wholeTopic\":true}").andExpect(status().is(expected));
        if (expected == 400) res.andExpect(jsonPath("$.errors[0].field").value("confirmPreLedgerErasures"));
    }

    @Test
    void preLedgerRejectionCarriesCompleteFromWhenALedgerIsInstalled() throws Exception {
        submit("{\"topic\":\"feed.v1\",\"scope\":[\"index\"],\"from\":\"2025-12-01T00:00:00Z\",\"to\":\"2025-12-02T00:00:00Z\"}")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.completeFrom").value(INSTALLED.toString()))
                .andExpect(jsonPath("$.errors[0].field").value("confirmPreLedgerErasures"))
                .andExpect(jsonPath("$.errors[0].message").value(org.hamcrest.Matchers.containsString("(complete_from " + INSTALLED + ")")));
    }

    @Test
    void preLedgerRejectionWithoutALedgerHasNoCompleteFrom() throws Exception {
        when(ledger.installedAt()).thenReturn(Optional.empty());
        submit("{\"topic\":\"feed.v1\",\"scope\":[\"index\"],\"from\":\"2025-12-01T00:00:00Z\",\"to\":\"2025-12-02T00:00:00Z\"}")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.completeFrom").doesNotExist())
                .andExpect(jsonPath("$.errors[0].field").value("confirmPreLedgerErasures"));
    }

    @Test
    void entityOnlyWholeTopicAsksTheRoutedAndSourceTypeTables() throws Exception {
        config.upsertEntityType("order", 16);
        config.upsertSource("order", "eo", "entity_only", List.of(new MatcherConfig(null, IdSource.VALUE, "$.id")));
        submit("{\"topic\":\"eo\",\"wholeTopic\":true,\"sourceTypes\":[\"fixture\"]}").andExpect(status().isBadRequest());
        verify(streams).range(new com.joxette.timeline.StreamSource.EntityType("order"));
        verify(streams).range(new com.joxette.timeline.StreamSource.EntityType("fixture"));
    }

    /** The runner claims the job after the service read it: the claim must survive a cancel and a resume. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"PENDING,cancel", "INTERRUPTED,resume"})
    void lostRaceKeepsTheClaimedRow(RerouteStatus initial, String op) throws Exception {
        jobs.insert(job("j1", initial));
        RerouteJobRepository racing = new RerouteJobRepository(conn) {
            @Override
            public java.util.Optional<RerouteJob> find(String id) throws java.sql.SQLException {
                java.util.Optional<RerouteJob> seen = super.find(id);
                if (!claimed) {   // after the service's first read, the runner claims it
                    claimed = true;
                    RerouteJob j = seen.orElseThrow();
                    update(new RerouteJob(j.id(), j.topic(), j.from(), j.to(), false, j.scope(), j.sourceTypes(),
                            RerouteStatus.RUNNING, "node-9", j.createdAt(), INSTALLED, null, "{\"pin\":1}",
                            new RerouteProgress(3, 10, 5, null, null, null), j.counts(), false, false, false, false, null));
                }
                return seen;
            }
            boolean claimed;
        };
        RerouteJobService svc = new RerouteJobService(racing, config, index, router, ledger, availability, props, runner, streams, new RerouteEstimator(lake));
        if (op.equals("cancel")) {
            RerouteJob out = svc.cancel("j1");
            assertThat(out.status()).isEqualTo(RerouteStatus.CANCELLING);   // the claimed job is running: the runner ends it
            assertThat(out.cancelRequested()).isTrue();
        } else {
            assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> svc.resume("j1")))
                    .isInstanceOf(com.joxette.api.error.ConflictException.class);
        }
        RerouteJob stored = jobs.find("j1").orElseThrow();
        assertThat(stored.status()).isEqualTo(op.equals("cancel") ? RerouteStatus.CANCELLING : RerouteStatus.RUNNING);
        assertThat(stored.node()).isEqualTo("node-9");
        assertThat(stored.pinnedJson()).isEqualTo("{\"pin\":1}");
        assertThat(stored.progress().chunksDone()).isEqualTo(3);
    }
}
