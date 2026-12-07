package com.joxette.timeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class JsonFieldSamplerTest {

    @Test
    void findsNestedPathsAndTheFirstArrayElementWithStatistics() {
        JsonFieldSampler s = new JsonFieldSampler();
        s.add("{\"status\":\"PAID\",\"order\":{\"id\":1,\"lines\":[{\"sku\":\"a\"},{\"sku\":\"b\"}]}}");
        s.add("{\"status\":\"OPEN\",\"order\":{\"id\":2}}");
        s.add("not json");
        s.add(null);
        List<FieldPath> paths = s.result();
        assertThat(paths).extracting(FieldPath::path)
                .containsExactly("$.order.id", "$.status", "$.order.lines[0].sku");
        FieldPath status = paths.get(1);
        assertThat(status.present()).isEqualTo(0.5);
        assertThat(status.distinct()).isEqualTo(2);
        assertThat(status.sampleValues()).containsExactly("PAID", "OPEN");
        assertThat(paths.get(0).sampleValues()).containsExactly("1", "2");
    }

    @Test
    void skipsKeysOutsideTheAllowlistAndStopsAtDepthSix() {
        JsonFieldSampler s = new JsonFieldSampler();
        s.add("{\"a b\":{\"x\":1},\"ok\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":1,\"g\":{\"h\":1}}}}}}}");
        assertThat(s.result()).extracting(FieldPath::path).containsExactly("$.ok.b.c.d.e.f");
    }

    @Test
    void capsPathsAndDistinctValues() {
        JsonFieldSampler s = new JsonFieldSampler();
        StringBuilder wide = new StringBuilder("{");
        for (int i = 0; i < 250; i++) wide.append(i == 0 ? "" : ",").append("\"k").append(i).append("\":").append(i);
        s.add(wide.append('}').toString());
        for (int i = 0; i < 1100; i++) s.add("{\"k1\":" + i + "}");
        List<FieldPath> paths = s.result();
        assertThat(paths).hasSize(JsonFieldSampler.MAX_PATHS);
        assertThat(paths.stream().filter(p -> p.path().equals("$.k1")).findFirst().orElseThrow().distinct())
                .isEqualTo(JsonFieldSampler.MAX_DISTINCT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "{\"n\":null}"})
    void countsNullAsTheNoneValue(String json) {
        JsonFieldSampler s = new JsonFieldSampler();
        s.add(json);
        assertThat(s.result()).allSatisfy(p -> assertThat(p.sampleValues()).containsExactly(StreamLimits.NONE));
    }
}
