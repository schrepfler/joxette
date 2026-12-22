package com.joxette.replay;

import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.replay.SolMatchService.SolBatchResult;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.sol.engine.SolOperation;
import com.sol.parser.SolParser;
import com.sol.parser.SolProgram;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link SolScanPartial}: scanning sequences page by page and merging the partials gives exactly what one scan over
 * all of them gives, and what {@link SolMatchService#matchAcrossEntities} reports for the same sequences.
 */
class SolScanPartialTest {

    private static final Instant T0 = Instant.EPOCH;
    private static final String QUERY = "match H(home) >> C(click)* >> search\nreplace C with null";

    /** 300 entities in id order: page 1 mixed, page 2 matches nothing (and holds an empty one), page 3 all match. */
    private static final List<LoadedSequence> SEQUENCES = fixture();

    private static List<LoadedSequence> fixture() {
        List<LoadedSequence> out = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            String id = "e%04d".formatted(i);
            List<String> names;
            if (i < 100) {
                names = switch (i % 3) {
                    case 0 -> withClicks(i % 4);
                    case 1 -> List.of("search", "home");
                    default -> List.of("view", "home", "click", "search", "view");
                };
            } else if (i < 200) {
                names = i == 150 ? List.of() : List.of("search", "home", "view");
            } else {
                names = withClicks(i % 5);
            }
            out.add(loaded(id, names, i));
        }
        return List.copyOf(out);
    }

    private static List<String> withClicks(int clicks) {
        List<String> names = new ArrayList<>(List.of("home"));
        for (int c = 0; c < clicks; c++) names.add("click");
        names.add("search");
        return names;
    }

    private static LoadedSequence loaded(String id, List<String> names, int seed) {
        List<EntityRecord> records = new ArrayList<>();
        long ts = 0;
        for (int k = 0; k < names.size(); k++) {
            ts += 1 + (seed * 7L + k * 3L) % 11;
            records.add(new EntityRecord(id, names.get(k), "t", 0, k, T0.plusSeconds(ts), T0.plusSeconds(ts),
                    null, null, List.of()));
        }
        return new LoadedSequence(id, records, Collections.nCopies(records.size(), Map.of()));
    }

    static Stream<Arguments> splits() {
        return Stream.of(
                Arguments.of(List.of(300)),
                Arguments.of(List.of(100, 100, 100)),
                Arguments.of(List.of(100, 150, 50)));
    }

    @ParameterizedTest
    @MethodSource("splits")
    void mergedPartialsEqualOneScan(List<Integer> sizes) throws SQLException {
        List<SolOperation> ops = SolParser.parseProgram(QUERY).bind(Map.of());
        double speed = 2.0;
        List<SolScanPartial> partials = new ArrayList<>();
        int at = 0;
        for (int size : sizes) {
            partials.add(SolScanPartial.scan(SEQUENCES.subList(at, at + size), ops, speed));
            at += size;
        }
        SolScanPartial whole = SolScanPartial.scan(SEQUENCES, ops, speed);

        SolScanPartial.Merged split = SolScanPartial.merge(partials);
        SolScanPartial.Merged one = SolScanPartial.merge(List.of(whole));

        assertThat(split.total()).isEqualTo(one.total()).isEqualTo(299);
        assertThat(split.matched()).isEqualTo(one.matched()).isPositive().isLessThan(299);
        assertThat(split.originalMs()).isEqualTo(one.originalMs());
        assertThat(split.replayedMs()).isEqualTo(one.replayedMs());
        assertThat(split.matchOperation()).isEqualTo(one.matchOperation()).isZero();
        assertThat(split.pattern()).isEqualTo(one.pattern()).isNotEmpty();
        assertThat(split.model()).isEqualTo(one.model()).isNotEmpty();
        // reach never rises down the chain
        assertThat(split.model()).extracting(SolMatchService.ModelRow::reached)
                .isSortedAccordingTo(java.util.Comparator.reverseOrder());
        assertThat(split.next()).isEqualTo(one.next()).isNotEmpty();
        assertThat(split.sunburst().build()).isEqualTo(one.sunburst().build());
        assertThat(partials.stream().flatMap(p -> p.matchedIds().stream()).toList()).isEqualTo(whole.matchedIds());
        assertThat(partials.stream().flatMap(p -> p.unmatchedIds().stream()).toList())
                .isEqualTo(whole.unmatchedIds());

        SolBatchResult batch = countMode(SolParser.parseProgram(QUERY), speed);
        assertThat(batch.totalSequences()).isEqualTo(split.total());
        assertThat(batch.matchedSequences()).isEqualTo(split.matched());
        assertThat(batch.originalTotalMs()).isEqualTo(split.originalMs());
        assertThat(batch.replayedTotalMs()).isEqualTo(split.replayedMs());
        assertThat(batch.matchOperation()).isEqualTo(split.matchOperation());
        assertThat(batch.model()).isEqualTo(split.model());
        assertThat(batch.next()).isEqualTo(split.next());
        assertThat(batch.sunburst()).isEqualTo(split.sunburst().build());
    }

    @SuppressWarnings("unchecked")
    private static SolBatchResult countMode(SolProgram program, double speed) throws SQLException {
        StreamSequenceLoader loader = mock(StreamSequenceLoader.class);
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of());
        when(loader.countEntities(eq("order"), any())).thenReturn((long) SEQUENCES.size());
        when(loader.loadPage(eq("order"), any(), any(), nullable(String.class), anyInt())).thenAnswer(inv -> {
            String after = inv.getArgument(3);
            int size = inv.getArgument(4);
            List<LoadedSequence> rest = SEQUENCES.stream()
                    .filter(s -> after == null || s.entityId().compareTo(after) > 0).toList();
            boolean more = rest.size() > size;
            List<LoadedSequence> page = more ? rest.subList(0, size) : rest;
            return new SequencePage(page, page.isEmpty() ? null : page.getLast().entityId(), more);
        });
        when(loader.loadEntities(eq("order"), anyList(), any(), any())).thenAnswer(inv -> {
            List<String> ids = inv.getArgument(1);
            return SEQUENCES.stream().filter(s -> ids.contains(s.entityId())).toList();
        });
        SolMatchService service = new SolMatchService(mock(EntityReplayService.class), loader, indexFields,
                new SequencePageCache(64L << 20, Ticker.systemTicker()));
        return service.matchAcrossEntities("order", program, Map.of(), new LoadOptions(null, null, null), speed,
                300, 25);
    }
}
