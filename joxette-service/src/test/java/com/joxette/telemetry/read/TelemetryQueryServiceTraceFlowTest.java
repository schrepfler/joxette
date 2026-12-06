package com.joxette.telemetry.read;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.telemetry.read.support.LocalTelemetryLake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TelemetryQueryServiceTraceFlowTest {

    static final String TRACE = "0af7651916cd43dd8448eb211c80319c";
    static final String OTHER = "1bf7651916cd43dd8448eb211c80319d";

    LocalTelemetryLake lake;
    TelemetryQueryService service;

    @BeforeEach
    void setUp() throws Exception {
        lake = LocalTelemetryLake.create();
        service = new TelemetryQueryService(lake, new TelemetrySql("main"), JsonMapper.builder().build());
    }

    @AfterEach
    void tearDown() throws Exception {
        lake.close();
    }

    private static Instant at(String hms) {
        return Instant.parse("2026-12-05T" + hms + "Z");
    }

    @Test
    void traceNestsChildrenUnderParentsOrderedByStart() throws Exception {
        lake.span(TRACE, "s1", null, "joxette.batch", "h:1", at("10:00:00"), 10_000_000, 0, "{\"topic\":\"orders\",\"records\":\"3\"}");
        lake.span(TRACE, "s3", "s1", "joxette.write", "h:1", at("10:00:00.006"), 3_000_000, 2, "{\"topic\":\"orders\",\"rows\":3}");
        lake.span(TRACE, "s2", "s1", "joxette.route", "h:1", at("10:00:00.001"), 2_000_000, 1, "{\"topic\":\"orders\"}");

        TraceView view = service.trace(TRACE);

        assertThat(view.spanCount()).isEqualTo(3);
        assertThat(view.durationNanos()).isEqualTo(10_000_000);
        assertThat(view.truncated()).isFalse();
        assertThat(view.roots()).singleElement().satisfies(root -> {
            assertThat(root.name()).isEqualTo("joxette.batch");
            assertThat(root.kind()).isEqualTo("INTERNAL");
            assertThat(root.attributes()).containsEntry("records", "3");
            assertThat(root.children()).extracting(SpanNode::name).containsExactly("joxette.route", "joxette.write");
            SpanNode write = root.children().get(1);
            assertThat(write.status()).isEqualTo("ERROR");
            assertThat(write.statusMessage()).isEqualTo("boom");
            assertThat(write.startOffsetNanos()).isEqualTo(6_000_000);
            assertThat(write.attributes()).containsEntry("rows", 3);
        });
    }

    @Test
    void aSpanWhoseParentIsMissingBecomesARoot() throws Exception {
        lake.span(TRACE, "s1", null, "joxette.batch", "h:1", at("10:00:00"), 1_000, 0, "{}");
        lake.span(TRACE, "s9", "gone", "joxette.write", "h:1", at("10:00:01"), 1_000, 0, "{}");

        assertThat(service.trace(TRACE).roots()).extracting(SpanNode::name).containsExactly("joxette.batch", "joxette.write");
    }

    @Test
    void anUnknownTraceIsNotFound() {
        assertThatThrownBy(() -> service.trace(TRACE)).isInstanceOf(ResourceNotFoundException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "xyz", "0AF7651916CD43DD8448EB211C80319C", "0af7651916cd43dd8448eb211c80319"})
    void traceIdMustBe32LowercaseHex(String id) {
        assertThatThrownBy(() -> TelemetryRequests.traceId(id)).isInstanceOf(ValidationException.class);
    }

    @Test
    void traceListReturnsRootSpansNewestFirstWithRunIdAndNameFilter() throws Exception {
        lake.span(TRACE, "a", null, "joxette.compaction", "h:1", at("10:00:00"), 5_000, 0, "{\"joxette.run.id\":\"42\"}");
        lake.span(OTHER, "b", null, "joxette.batch", "h:2", at("10:00:30"), 5_000, 2, "{}");
        lake.span(OTHER, "c", "b", "joxette.write", "h:2", at("10:00:31"), 5_000, 0, "{}");

        List<TraceSummary> all = service.traces(at("09:59:00"), at("10:01:00"), null, 100);
        assertThat(all).extracting(TraceSummary::traceId).containsExactly(OTHER, TRACE);
        assertThat(all.getFirst().status()).isEqualTo("ERROR");
        assertThat(all.get(1).runId()).isEqualTo(42L);
        assertThat(all.getFirst().runId()).isNull();

        assertThat(service.traces(at("09:59:00"), at("10:01:00"), "joxette.compaction", 100))
                .extracting(TraceSummary::name).containsExactly("joxette.compaction");
    }

    @Test
    void flowHasInstanceTopicAndTableEdgesWithWriteRates() throws Exception {
        Instant start = at("09:00:00");
        lake.sum(at("10:00:00"), start, TelemetryMetricNames.MESSAGES_WRITTEN, 1000, "h:1", "{\"topic\":\"orders\"}", true);
        lake.sum(at("10:00:30"), start, TelemetryMetricNames.MESSAGES_WRITTEN, 1300, "h:1", "{\"topic\":\"orders\"}", true);
        lake.span(TRACE, "w", null, "joxette.write", "h:1", at("10:00:10"), 1_000, 0,
                "{\"topic\":\"orders\",\"tables\":\"entity_order,general_orders\"}");

        FlowGraph g = service.flow(at("10:00:00"), at("10:01:00"));

        assertThat(g.nodes()).extracting(FlowNode::id).containsExactly(
                "instance:h:1", "table:entity_order", "table:general_orders", "topic:orders");
        assertThat(g.edges()).containsExactly(
                new FlowEdge("instance:h:1->topic:orders", "instance:h:1", "topic:orders", 5.0),
                new FlowEdge("topic:orders->table:entity_order", "topic:orders", "table:entity_order", null),
                new FlowEdge("topic:orders->table:general_orders", "topic:orders", "table:general_orders", null));
    }

    @Test
    void flowWindowMustBeOrdered() {
        assertThatThrownBy(() -> TelemetryRequests.window(at("10:01:00"), at("10:00:00"), TelemetryRequests.MAX_FLOW_WINDOW))
                .isInstanceOf(ValidationException.class);
    }

    @Test
    void duplicateSpanRowsAreKeptOnce() throws Exception {
        lake.span(TRACE, "s1", null, "joxette.batch", "h:1", at("10:00:00"), 1_000, 0, "{}");
        lake.span(TRACE, "s1", null, "joxette.batch", "h:1", at("10:00:00"), 1_000, 0, "{}");
        lake.span(TRACE, "s2", "s1", "joxette.write", "h:1", at("10:00:01"), 1_000, 0, "{}");

        TraceView view = service.trace(TRACE);
        assertThat(view.spanCount()).isEqualTo(2);
        assertThat(view.roots()).singleElement().satisfies(r -> assertThat(r.children()).hasSize(1));
    }

    @Test
    void aSelfParentedSpanIsARoot() throws Exception {
        lake.span(TRACE, "s1", "s1", "joxette.batch", "h:1", at("10:00:00"), 1_000, 0, "{}");

        assertThat(service.trace(TRACE).roots()).extracting(SpanNode::spanId).containsExactly("s1");
    }

    @Test
    void aParentCycleDoesNotLoseSpans() throws Exception {
        lake.span(TRACE, "a", "b", "joxette.route", "h:1", at("10:00:00"), 1_000, 0, "{}");
        lake.span(TRACE, "b", "a", "joxette.write", "h:1", at("10:00:01"), 1_000, 0, "{}");

        TraceView view = service.trace(TRACE);
        assertThat(view.roots()).singleElement().satisfies(r -> {
            assertThat(r.spanId()).isEqualTo("a");
            assertThat(r.children()).extracting(SpanNode::spanId).containsExactly("b");
        });
    }

    @Test
    void aDeepChainDoesNotOverflowTheStack() throws Exception {
        int depth = 5000;
        for (int i = 0; i < depth; i++) {
            lake.span(TRACE, "s" + i, i == 0 ? null : "s" + (i - 1), "joxette.route", "h:1",
                    at("10:00:00").plusMillis(i), 1_000, 0, "{}");
        }

        TraceView view = service.trace(TRACE);
        assertThat(view.spanCount()).isEqualTo(depth);
        int levels = 0;
        for (SpanNode n = view.roots().getFirst(); n != null; n = n.children().isEmpty() ? null : n.children().getFirst()) {
            levels++;
        }
        assertThat(levels).isEqualTo(depth);
    }

    @Test
    void aTraceOverTheSpanCapIsTruncated() throws Exception {
        for (int i = 0; i <= TelemetryQueryService.MAX_TRACE_SPANS; i++) {
            lake.span(TRACE, "s" + i, i == 0 ? null : "s0", "joxette.route", "h:1",
                    at("10:00:00").plusMillis(i), 1_000, 0, "{}");
        }

        TraceView view = service.trace(TRACE);
        assertThat(view.truncated()).isTrue();
        assertThat(view.spanCount()).isEqualTo(10_000);
    }

    @ParameterizedTest
    @ValueSource(strings = {"42.0", "abc", "", " ", "99999999999999999999"})
    void aNonIntegerRunIdIsNull(String runId) throws Exception {
        lake.span(TRACE, "a", null, "joxette.compaction", "h:1", at("10:00:00"), 5_000, 0,
                "{\"joxette.run.id\":\"" + runId + "\"}");

        assertThat(service.traces(at("09:59:00"), at("10:01:00"), null, 100))
                .singleElement().satisfies(s -> assertThat(s.runId()).isNull());
    }

    @ParameterizedTest
    @CsvSource(value = {"0,", "1001,", "-1,"})
    void limitOutOfRangeIsRejected(int limit) {
        assertThatThrownBy(() -> TelemetryRequests.limit(limit)).isInstanceOf(ValidationException.class);
    }

    @Test
    void limitDefaultsAndAcceptsTheBounds() {
        assertThat(TelemetryRequests.limit(null)).isEqualTo(100);
        assertThat(TelemetryRequests.limit(1)).isEqualTo(1);
        assertThat(TelemetryRequests.limit(1000)).isEqualTo(1000);
    }

    @Test
    void windowRejectsNullsAndEqualOrReversedBounds() {
        assertThatThrownBy(() -> TelemetryRequests.window(null, at("10:00:00"), TelemetryRequests.MAX_FLOW_WINDOW)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> TelemetryRequests.window(at("10:00:00"), null, TelemetryRequests.MAX_FLOW_WINDOW)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> TelemetryRequests.window(at("10:00:00"), at("10:00:00"), TelemetryRequests.MAX_FLOW_WINDOW)).isInstanceOf(ValidationException.class);
    }
}
