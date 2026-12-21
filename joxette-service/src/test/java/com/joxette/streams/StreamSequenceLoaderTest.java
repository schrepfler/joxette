package com.joxette.streams;

import com.joxette.api.error.ValidationException;
import com.joxette.replay.CursorSigningKeyTestExtension;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.EntityReplayService.SessionStart;
import com.joxette.replay.EntityReplayService.WindowCount;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.StreamQueryExecutor;
import org.duckdb.DuckDBConnection;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(CursorSigningKeyTestExtension.class)
class StreamSequenceLoaderTest {

    private static final String TYPE = "order";
    private static final Instant T1 = Instant.parse("2024-05-01T10:00:00Z");

    private Connection duckDB;
    private EntityReplayService service;
    private StreamSequenceLoader loader;
    private long offset;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        service = new EntityReplayService(DSL.using(duckDB, SQLDialect.DUCKDB), duckDB,
                new com.joxette.config.JoxetteProperties());
        loader = new StreamSequenceLoader(service);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    private void row(String id, String type, Instant ts) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, id, DuckDBTestSupport.bucketOf(duckDB, TYPE, id), type,
                "orders.events", 0, offset++, ts, Instant.now(), id, "{}".getBytes());
    }

    @Test
    void loadsInTimestampOrder() throws Exception {
        row("e1", "B", T1.plusSeconds(20));
        row("e1", "A", T1);
        row("e1", "C", T1.plusSeconds(10));
        row("e2", "X", T1);

        List<EntityRecord> out = loader.load(TYPE, "e1",
                StreamSequenceLoader.LoadOptions.of(null, null, null));

        assertThat(out).extracting(EntityRecord::messageType).containsExactly("A", "C", "B");
    }

    @Test
    void messageTypesFilter() throws Exception {
        row("e1", "A", T1);
        row("e1", "B", T1.plusSeconds(1));
        row("e1", "C", T1.plusSeconds(2));
        var src = new StreamDefinition.SourceOptions(List.of("A", "C"), null, null, null, null);

        List<EntityRecord> out = loader.load(TYPE, "e1", StreamSequenceLoader.LoadOptions.of(src, null, null));

        assertThat(out).extracting(EntityRecord::messageType).containsExactly("A", "C");
    }

    @Test
    void sessionStartsArePagedByFirstTimestampThenId() throws Exception {
        row("e1", "A", T1.plusSeconds(5));
        row("e2", "A", T1);
        row("e2", "A", T1.plusSeconds(9));
        row("e3", "A", T1);

        List<SessionStart> p1 = service.sessionStarts(TYPE, null, null, null, null, 2);
        assertThat(p1).containsExactly(new SessionStart("e2", T1), new SessionStart("e3", T1));
        List<SessionStart> p2 = service.sessionStarts(TYPE, null, null, null, p1.get(1), 2);
        assertThat(p2).containsExactly(new SessionStart("e1", T1.plusSeconds(5)));
    }

    @Test
    void windowToIsInclusiveForLoadSessionStartsAndCount() throws Exception {
        Instant to = T1.plusSeconds(10);
        row("e1", "A", T1);
        row("e2", "A", to);
        row("e2", "A", to.plusSeconds(1));

        var opts = StreamSequenceLoader.LoadOptions.of(null, T1, to);
        assertThat(loader.load(TYPE, "e2", opts)).hasSize(1);
        assertThat(service.sessionStarts(TYPE, T1, to, null, null, 10))
                .containsExactly(new SessionStart("e1", T1), new SessionStart("e2", to));
        assertThat(service.countWindow(TYPE, T1, to, null)).isEqualTo(new WindowCount(2, 2));
    }

    @Test
    void countWindow() throws Exception {
        row("e1", "A", T1);
        row("e1", "A", T1.plusSeconds(1));
        row("e2", "A", T1);
        row("e3", "A", T1.plusSeconds(2));

        assertThat(service.countWindow(TYPE, null, null, null)).isEqualTo(new WindowCount(3, 4));
        assertThat(service.countWindow(TYPE, T1.plusSeconds(1), null, null)).isEqualTo(new WindowCount(2, 2));
    }

    @Test
    void sessionStartsAndCountKeepOnlyTheMessageTypes() throws Exception {
        row("e1", "X", T1);                    // excluded: e1's session starts at its first kept row
        row("e1", "A", T1.plusSeconds(30));
        row("e2", "A", T1.plusSeconds(10));
        row("e3", "X", T1.plusSeconds(1));     // only excluded rows: no session
        List<String> types = List.of("A");

        assertThat(service.sessionStarts(TYPE, null, null, types, null, 10)).containsExactly(
                new SessionStart("e2", T1.plusSeconds(10)), new SessionStart("e1", T1.plusSeconds(30)));
        assertThat(service.countWindow(TYPE, null, null, types)).isEqualTo(new WindowCount(2, 2));
        assertThat(service.countWindow(TYPE, null, null, null)).isEqualTo(new WindowCount(3, 4));
    }

    @Test
    void missingTableIsEmpty() throws Exception {
        assertThat(service.sessionStarts("nosuch", null, null, null, null, 5)).isEmpty();
        assertThat(service.countWindow("nosuch", null, null, null)).isEqualTo(new WindowCount(0, 0));
    }

    static Stream<StreamSequenceLoader.LoadOptions> loadOptions() {
        return Stream.of(
                new StreamSequenceLoader.LoadOptions(null, null, null),
                new StreamSequenceLoader.LoadOptions(T1.plusSeconds(1), T1.plusSeconds(2), null),
                new StreamSequenceLoader.LoadOptions(null, null, List.of("B")));
    }

    @ParameterizedTest
    @MethodSource("loadOptions")
    void batchedLoadEqualsThePerEntityLoad(StreamSequenceLoader.LoadOptions opts) throws Exception {
        row("e1", "A", T1);
        row("e1", "B", T1.plusSeconds(1));
        row("e1", "C", T1.plusSeconds(2));
        row("e2", "B", T1.plusSeconds(1));
        try (Connection base = ((DuckDBConnection) duckDB).duplicate();
             StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            StreamSequenceLoader batched = new StreamSequenceLoader(service, executor);

            assertThat(batched.load(TYPE, "e1", opts)).isNotEmpty().isEqualTo(loader.load(TYPE, "e1", opts));
        }
    }

    static Stream<StreamDefinition.SourceOptions> rejected() {
        return Stream.of(
                new StreamDefinition.SourceOptions(null, null, null, 5, null),
                new StreamDefinition.SourceOptions(null, null, null, null, DedupPolicy.VALUE));
    }

    @ParameterizedTest
    @MethodSource("rejected")
    void unsupportedSourceOptionsThrow(StreamDefinition.SourceOptions src) {
        assertThatThrownBy(() -> StreamSequenceLoader.LoadOptions.of(src, null, null))
                .isInstanceOf(ValidationException.class);
    }
}
