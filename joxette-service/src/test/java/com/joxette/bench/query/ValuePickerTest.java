package com.joxette.bench.query;

import com.joxette.bench.BenchStore;
import com.joxette.bench.data.SyntheticGenerator;
import com.joxette.bench.data.Tier;
import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.lake.LakeBuilder;
import com.joxette.bench.lake.Layout;
import com.joxette.bench.query.BenchCase.FilterKind;
import com.joxette.bench.query.BenchCase.Frequency;
import com.joxette.bench.query.BenchCase.Window;
import com.joxette.timeline.StreamSql;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ValuePicker} on S0 (10 000 messages over one hour), read from the L3 lake as L0 (Review Focus 4). S0's 15-minute
 * window holds about 2 500 rows, so its rarest possible share (one row, 0.04 %) is more than ×3 above the rare target
 * (0.01 %): every rare pick there is no value. The long field's top value is far below 20 %: no common long value.
 */
@Tag("benchmark")
class ValuePickerTest {

    static final Instant END = Instant.parse("2026-12-01T00:30:00Z");

    @TempDir static Path dir;
    static BenchStore store;
    static BuiltLake lake;
    static CaseRunner runner;
    static Connection conn;
    static final ValuePicker PICKER = new ValuePicker();

    @BeforeAll
    static void setUp() throws Exception {
        store = BenchStore.start();
        LakeBuilder builder = new LakeBuilder(store, dir, LakeBuilder.committedProfile());
        SyntheticGenerator gen = new SyntheticGenerator(LakeBuilder.committedProfile(), 42L, END);
        lake = builder.build(Layout.L3, "s0", () -> gen.generate(Tier.S0));
        runner = new CaseRunner(store);
        conn = runner.connect(lake);
    }

    @AfterAll
    static void tearDown() throws Exception {
        try {
            if (conn != null) conn.close();
            if (runner != null) runner.close();
        } finally {
            if (store != null) store.close();
        }
    }

    static Stream<Arguments> cases() {
        Stream.Builder<Arguments> out = Stream.builder();
        for (FilterKind k : new FilterKind[] {FilterKind.ONLY_ENTITY, FilterKind.ONLY_STRING, FilterKind.ONLY_LONG}) {
            for (Frequency f : Frequency.values()) {
                for (Window w : Window.values()) out.add(Arguments.of(k, f, w));
            }
        }
        return out.build();
    }

    @ParameterizedTest(name = "{0} {1} {2}")
    @MethodSource("cases")
    void aPickedValueIsWithinThreeTimesTheTargetAndItsShareIsTrue(FilterKind kind, Frequency f, Window w) throws Exception {
        ValuePicker.Selection s = PICKER.select(conn, lake, kind, f, w);
        Optional<ValuePicker.PickedValue> picked = PICKER.pick(conn, lake, kind, f, w);
        System.out.printf("[value-pick] %s %s %s: %s%n", kind, f, w,
                picked.map(p -> p.value() + " at " + ValuePicker.percent(p.share())).orElse(s.skipReason()));
        assertThat(s.closest()).as("the window has values").isNotNull();
        assertThat(recount(kind, s.closest().value(), w)).as("share of %s", s.closest().value())
                .isCloseTo(s.closest().share(), org.assertj.core.data.Offset.offset(1e-12));
        if (picked.isPresent()) {
            assertThat(picked.get().share()).isBetween(f.share() / 3, f.share() * 3);
        } else {
            double ratio = s.closest().share() / f.share();
            assertThat(ratio < 1.0 / 3 || ratio > 3).as("ratio %s", ratio).isTrue();
            assertThat(s.skipReason()).startsWith("no value at " + ValuePicker.percent(f.share()));
        }
    }

    @ParameterizedTest
    @EnumSource(value = FilterKind.class, names = {"ONLY_ENTITY", "ONLY_STRING", "ONLY_LONG"})
    void aRareValueIn15MinutesIsNoValue(FilterKind kind) throws Exception {
        assertThat(PICKER.pick(conn, lake, kind, Frequency.RARE, Window.M15)).isEmpty();
        assertThat(PICKER.select(conn, lake, kind, Frequency.RARE, Window.M15).skipReason())
                .matches("no value at 0\\.0100 % \\(closest [0-9.]+ %\\)");
    }

    @ParameterizedTest
    @EnumSource(Window.class)
    void theLongFieldHasNoCommonValue(Window w) throws Exception {
        assertThat(PICKER.pick(conn, lake, FilterKind.ONLY_LONG, Frequency.COMMON, w)).isEmpty();
    }

    @Test
    void someValuesArePicked() throws Exception {
        assertThat(PICKER.pick(conn, lake, FilterKind.ONLY_STRING, Frequency.MEDIUM, Window.H6)).isPresent();
        assertThat(PICKER.pick(conn, lake, FilterKind.ONLY_ENTITY, Frequency.RARE, Window.H6)).isPresent();
    }

    @ParameterizedTest
    @EnumSource(Frequency.class)
    void hideTakesTheOnlyStringValue(Frequency f) throws Exception {
        assertThat(PICKER.select(conn, lake, FilterKind.HIDE_STRING, f, Window.H6))
                .isEqualTo(PICKER.select(conn, lake, FilterKind.ONLY_STRING, f, Window.H6));
    }

    /** The value's share of the window's general rows, counted independently of the picker. */
    static double recount(FilterKind kind, String value, Window w) throws Exception {
        String general = "lake.main." + lake.generalTable();
        String window = " kafka_timestamp >= make_timestamptz(" + StreamSql.micros(w.from(lake.newest()))
                + ") AND kafka_timestamp < make_timestamptz(" + StreamSql.micros(w.to(lake.newest())) + ")";
        String matching = switch (kind) {
            case ONLY_ENTITY -> "SELECT count(*) FROM " + general + " g WHERE" + window + " AND EXISTS (SELECT 1 FROM "
                    + "lake.main.entity_fixture e WHERE e.kafka_partition = g.kafka_partition AND e.kafka_offset = "
                    + "g.kafka_offset AND e.entity_id = ?)";
            default -> "SELECT count(*) FROM " + general + " WHERE" + window + " AND json_extract_string(decode(kafka_value), '"
                    + (kind == FilterKind.ONLY_LONG ? QueryFactory.Fields.of(lake.plan()).longField()
                    : QueryFactory.Fields.of(lake.plan()).stringField()).expression() + "') = ?";
        };
        long n;
        long total;
        try (PreparedStatement ps = conn.prepareStatement(matching)) {
            ps.setString(1, value);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                n = rs.getLong(1);
            }
        }
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM " + general + " WHERE" + window);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            total = rs.getLong(1);
        }
        return (double) n / total;
    }
}
