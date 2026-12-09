package com.joxette.timeline;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamQueryMatcherTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = T0.plusSeconds(60);

    @Test
    void parsesLanesFiltersAndDimChips() {
        StreamQuery q = StreamQuery.of("feed", null, null, "matcher:fixture", "entity:fixture",
                new String[]{"only:matcher:fixture:42", "hide:matcher:fixture:(none)"}, null,
                new String[]{"matcher:market:7"}, T0, T1);

        assertThat(q.lanesBy()).isEqualTo(new StreamDimension(StreamDimension.Kind.MATCHER, "fixture"));
        assertThat(q.lanesBy().wire()).isEqualTo("matcher:fixture");
        assertThat(q.serverFilters()).extracting(StreamFilter::value).containsExactly("42", "(none)");
        assertThat(q.matcherTypes()).containsExactly("fixture", "market");
    }

    @ParameterizedTest(name = "lanes {0}, filter {1}, entity {2}")
    @CsvSource(delimiter = '|', value = {
            "matcher:Bad-Type | | ",
            "partition       | only:matcher:fixture:abc | ",
            "partition       | only:matcher:fixture:-1  | ",
            "matcher:fixture | | fixture:f-1",
            "partition       | only:matcher:fixture:1   | fixture:f-1"})
    void rejectsBadTypes_nonIdValues_andNonTopicSources(String lanes, String filter, String entity) {
        assertThatThrownBy(() -> StreamQuery.of(entity == null ? "feed" : null, entity, null, lanes, null,
                filter == null ? null : new String[]{filter}, null, T0, T1)).isInstanceOf(ValidationException.class);
    }

    @Test
    void followRejectsMatcherDimChipsOnAnEntitySource() {
        assertThatThrownBy(() -> StreamQuery.forFollow(null, "fixture:f-1", null, null, null, null,
                new String[]{"matcher:fixture:1"})).isInstanceOf(ValidationException.class);
    }

    /** /values and /matchers check before reading anything: a matcher dimension needs topics, names a valid type. */
    @Test
    void valuesAndMatchers_rejectNonTopicSourcesAndBadTypes() {
        StreamService service = new StreamService(null, null, null, null);
        StreamDimension matcher = new StreamDimension(StreamDimension.Kind.MATCHER, "fixture");

        assertThatThrownBy(() -> service.values(new StreamSource.Entity("fixture", "f-1"), matcher, java.util.List.of(), null, 10,
                T0, T1)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> service.values(new StreamSource.EntityType("fixture"), matcher, java.util.List.of(), null, 10,
                T0, T1)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> service.matchers(new StreamSource.EntityType("fixture"), "fixture"))
                .isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> service.matchers(new StreamSource.Topics(java.util.List.of("feed")), "Bad-Type"))
                .isInstanceOf(ValidationException.class);
    }
}
