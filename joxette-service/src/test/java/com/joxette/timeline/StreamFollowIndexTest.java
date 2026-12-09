package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.MessageRouter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Live events read entity ids from the bus metadata when the session's attribution set trusts the stamp (spec 8.6). */
class StreamFollowIndexTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final String KNOWN = "00000000000000d1";
    /** The session's attribution set: KNOWN routes exactly the types the live router routes today. */
    static final IndexReadResolver.Attribution TRUSTED = new IndexReadResolver.Attribution(Map.of(KNOWN, Set.of("fixture", "market")));

    static MessageRouter router() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(new EntityRoute("fixture", "f-router", 0, null, "feed"),
                new EntityRoute("market", "m-router", 0, null, "feed")));
        return router;
    }

    static EntityAttributor attributor() {
        return new EntityAttributor(router());
    }

    static String metadata(String stamp) {
        return stamp == null ? null : "{\"entities\":{\"fixture\":\"f-meta\",\"market\":\"m-meta\"},\"stamp\":\"" + stamp + "\"}";
    }

    static String value(String json) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes());
    }

    static CassetteRecord topicRecord(String stamp) {
        return new CassetteRecord("feed", 0, 1, T0, T0, "k", value("{}"), List.of(), null, metadata(stamp));
    }

    static EntityRecord entityRecord(String stamp) {
        return new EntityRecord("f-1", null, "feed", 0, 1, T0, T0, "k", value("{}"), List.of(), metadata(stamp));
    }

    @ParameterizedTest(name = "stamp {0} -> lane {1}")
    @CsvSource({"00000000000000d1, f-meta", "ffffffffffffffff, f-router", ", f-router"})
    void topicRecords_readEntityLanesFromTrustedBusMetadata(String stamp, String lane) {
        StreamQuery q = StreamQuery.forFollow("feed", null, null, "entity:fixture", null, null);

        StreamEvent e = StreamFollowService.toEvent(topicRecord(stamp), q, attributor(), TRUSTED);

        assertThat(e.lane()).isEqualTo(lane);
        assertThat(e.entity().id()).isEqualTo(lane);
    }

    @ParameterizedTest(name = "stamp {0}, dim {1}: entity {2}, dimmed {3}")
    @CsvSource({
            "00000000000000d1, m-meta,   f-meta,   false",
            "00000000000000d1, m-router, f-meta,   true",
            "ffffffffffffffff, m-router, f-router, false",
            ",                 m-meta,   f-router, true",
    })
    void topicRecords_attributeAndJudgeDimChipsFromTrustedBusMetadata(String stamp, String market, String entity, boolean dimmed) {
        StreamQuery q = StreamQuery.forFollow("feed", null, null, "partition", null, null, new String[]{"entity:market:" + market});

        StreamEvent e = StreamFollowService.toEvent(topicRecord(stamp), q, attributor(), TRUSTED);

        assertThat(e.entity()).isEqualTo(new StreamEntityRef("fixture", entity));
        assertThat(e.dimmed()).isEqualTo(dimmed);
    }

    @Test
    void aTrustedStamp_withoutEntityValues_attributesWithoutTheRouter() {
        MessageRouter router = router();

        StreamEvent e = StreamFollowService.toEvent(topicRecord(KNOWN), StreamQuery.forFollow("feed", null, null, "partition", null, null),
                new EntityAttributor(router), TRUSTED);

        assertThat(e.entity()).isEqualTo(new StreamEntityRef("fixture", "f-meta"));
        verify(router, never()).resolveEntityRoutes(any());
    }

    @ParameterizedTest(name = "stamp {0}, only market {1}: kept={2}")
    @CsvSource({"00000000000000d1, m-meta, true", "00000000000000d1, m-router, false", ", m-router, true", ", m-meta, false"})
    void entityRecords_readOtherTypesFiltersFromTrustedBusMetadata(String stamp, String market, boolean kept) {
        StreamQuery only = StreamQuery.forFollow(null, "fixture:f-1", null, null, null, new String[]{"only:entity:market:" + market});

        assertThat(StreamFollowService.toEvent(entityRecord(stamp), "fixture", only, attributor(), TRUSTED) != null).isEqualTo(kept);
    }

    /**
     * History judges a dim chip of another type than the rows' entity table by the router (entity sources and entity lanes
     * carry no metadata attribution), so live does too, even when the stamp is trusted.
     */
    @ParameterizedTest(name = "{0}: dim market {1} -> dimmed {2}")
    @CsvSource({
            "entity, m-router, false", "entity, m-meta, true",
            "lanes,  m-router, false", "lanes,  m-meta, true",
    })
    void dimChipsOnAnotherEntityType_areJudgedByTheRouter_likeHistory(String source, String market, boolean dimmed) {
        String[] dims = {"entity:market:" + market};
        StreamEvent e = source.equals("entity")
                ? StreamFollowService.toEvent(entityRecord(KNOWN), "fixture",
                        StreamQuery.forFollow(null, "fixture:f-1", null, null, null, null, dims), attributor(), TRUSTED)
                : StreamFollowService.toEvent(topicRecord(KNOWN),
                        StreamQuery.forFollow("feed", null, null, "entity:fixture", null, null, dims), attributor(), TRUSTED);

        assertThat(e.dimmed()).isEqualTo(dimmed);
        if (source.equals("lanes")) assertThat(e.lane()).isEqualTo("f-meta");   // the lane itself is ingest-time, like the entity table
    }

    /** With a filter on another type, the filter reads trusted metadata while that type's dim chip still reads the router. */
    @ParameterizedTest(name = "{0}: dim market {1} -> dimmed {2}")
    @CsvSource({
            "entity, m-router, false", "entity, m-meta, true",
            "lanes,  m-router, false", "lanes,  m-meta, true",
    })
    void aFilterAndADimChipOnTheSameOtherType_readMetadataAndRouterRespectively(String source, String market, boolean dimmed) {
        String[] filters = {"only:entity:market:m-meta"};
        String[] dims = {"entity:market:" + market};
        StreamEvent e = source.equals("entity")
                ? StreamFollowService.toEvent(entityRecord(KNOWN), "fixture",
                        StreamQuery.forFollow(null, "fixture:f-1", null, null, null, filters, dims), attributor(), TRUSTED)
                : StreamFollowService.toEvent(topicRecord(KNOWN),
                        StreamQuery.forFollow("feed", null, null, "entity:fixture", null, filters, dims), attributor(), TRUSTED);

        assertThat(e).isNotNull();
        assertThat(e.dimmed()).isEqualTo(dimmed);
    }

    /** Reads off: the session's set is NONE, and every event is exactly today's (the 3/4-argument overloads). */
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "partition|",
            "entity:fixture|",
            "partition|entity:market:m-router",
            "partition|entity:market:m-meta",
            "json:$.a|",
    })
    void readsOff_eventsAreTodays(String lanes, String dim) {
        String[] dims = dim == null ? null : new String[]{dim};
        StreamQuery q = StreamQuery.forFollow("feed", null, null, lanes, null, new String[]{"hide:entity:market:m-meta"}, dims);
        StreamQuery eq = StreamQuery.forFollow(null, "fixture:f-1", null, null, null, new String[]{"only:entity:market:m-router"}, dims);
        for (String stamp : new String[]{KNOWN, null}) {
            assertThat(StreamFollowService.toEvent(topicRecord(stamp), q, attributor(), IndexReadResolver.Attribution.NONE))
                    .isEqualTo(StreamFollowService.toEvent(topicRecord(stamp), q, attributor()));
            assertThat(StreamFollowService.toEvent(entityRecord(stamp), "fixture", eq, attributor(), IndexReadResolver.Attribution.NONE))
                    .isEqualTo(StreamFollowService.toEvent(entityRecord(stamp), "fixture", eq, attributor()));
        }
    }

    @Test
    void indexedRoutes_areTheTrustedStampsTypes_sorted() {
        String md = "{\"entities\":{\"market\":\"m\",\"fixture\":\"f\",\"extra\":\"x\"},\"stamp\":\"" + KNOWN + "\"}";

        assertThat(StreamFollowService.indexedRoutes(md, TRUSTED)).containsExactly(Map.entry("fixture", "f"), Map.entry("market", "m"));
        assertThat(StreamFollowService.indexedRoutes(md, IndexReadResolver.Attribution.NONE)).isNull();
        assertThat(StreamFollowService.indexedRoutes("not json", TRUSTED)).isNull();
        assertThat(StreamFollowService.indexedRoutes(null, TRUSTED)).isNull();
        assertThat(StreamFollowService.indexedRoutes("{\"entities\":{}}", TRUSTED)).isNull();
    }
}
