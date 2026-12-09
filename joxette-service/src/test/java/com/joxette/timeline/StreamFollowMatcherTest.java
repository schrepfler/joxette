package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class StreamFollowMatcherTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final String KNOWN = "00000000000000f1";
    /** The session's S_T per matcher type, as {@link IndexReadResolver#matcherStamps} resolves it once per session. */
    static final Map<String, Set<String>> STAMPS = Map.of("fixture", Set.of(KNOWN));

    static CassetteRecord record(String stamp) {
        String md = stamp == null ? null
                : "{\"entities\":{\"fixture\":\"f-1\"},\"matched\":{\"fixture\":42},\"stamp\":\"" + stamp + "\"}";
        return new CassetteRecord("feed", 0, 1, T0, T0, "k",
                Base64.getUrlEncoder().withoutPadding().encodeToString("{}".getBytes()), List.of(), null, md);
    }

    @ParameterizedTest(name = "stamp {0} -> lane {1}")
    @CsvSource({"00000000000000f1, 42", "ffffffffffffffff, (none)", ", (none)"})
    void matcherLanes_comeFromKnownBusMetadata_likeHistory(String stamp, String lane) {
        StreamQuery q = StreamQuery.forFollow("feed", null, null, "matcher:fixture", null, null);

        assertThat(StreamFollowService.toEvent(record(stamp), q, null, IndexReadResolver.Attribution.NONE, STAMPS).lane()).isEqualTo(lane);
    }

    @ParameterizedTest(name = "{0}: kept={1}")
    @CsvSource({"only:matcher:fixture:42, true", "hide:matcher:fixture:42, false", "only:matcher:fixture:(none), false",
            "only:matcher:fixture:7, false"})
    void matcherFilters_applyToLiveRecords(String filter, boolean kept) {
        StreamQuery q = StreamQuery.forFollow("feed", null, null, "partition", null, new String[]{filter});

        assertThat(StreamFollowService.toEvent(record(KNOWN), q, null, IndexReadResolver.Attribution.NONE, STAMPS) != null).isEqualTo(kept);
    }

    @ParameterizedTest(name = "session S_T {0} -> lane {1}")
    @CsvSource({"empty, (none)", "other, (none)"})
    void withoutTheStampInTheSessionsS_T_theLaneIsNone(String set, String lane) {
        StreamQuery q = StreamQuery.forFollow("feed", null, null, "matcher:fixture", null, null);
        Map<String, Set<String>> stamps = set.equals("empty") ? Map.of() : Map.of("fixture", Set.of("00000000000000aa"));

        assertThat(StreamFollowService.toEvent(record(KNOWN), q, null, IndexReadResolver.Attribution.NONE, stamps).lane())
                .isEqualTo(lane);
    }
}
