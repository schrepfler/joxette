package com.joxette.bench.data;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ShapeProfilerTest {

    static final Instant T0 = Instant.parse("2026-12-10T00:00:00Z");

    /** A replay NDJSON line as {@code GET /v1/cassettes/topics/{topic}} streams it (value as unpadded base64url). */
    static String line(int partition, long offset, Instant ts, String key, String json) {
        String value = Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        return "{\"topic\":\"feed.betgenius.fixture.v1\",\"partition\":" + partition + ",\"offset\":" + offset
                + ",\"timestamp\":\"" + ts + "\",\"recordedAt\":\"" + ts + "\",\"key\":\"" + key + "\",\"value\":\""
                + value + "\",\"headers\":[{\"key\":\"__TypeId__\",\"value\":\"com.example.SecretClass\"}]}";
    }

    @Test
    void profileHoldsNoValues(@TempDir Path dir) throws Exception {
        List<String> lines = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            lines.add(line(i % 2, i, T0.plusSeconds(i * 10L), "k-secret-key",
                    "{\"fixture\":{\"id\":987654,\"homeTeam\":\"secret-team\",\"odds\":2.75,\"live\":true}}"));
        }
        for (int i = 6; i < 10; i++) {
            lines.add(line(i % 2, i, T0.plusSeconds(i * 10L), "k-secret-key",
                    "{\"marketSet\":{\"fixtureId\":987654,\"markets\":[{\"name\":\"secret-team\",\"id\":555111}]}}"));
        }
        Path seed = dir.resolve("seed.ndjson");
        Files.write(seed, lines);

        ShapeProfile profile = ShapeProfiler.derive(seed, "fixture");
        Path out = dir.resolve("shape.json");
        profile.save(out);
        String json = Files.readString(out);

        assertThat(json).doesNotContain("secret-team", "987654", "555111", "2.75", "k-secret-key", "SecretClass");
        assertThat(json).contains("\"string\"", "\"long\"", "\"double\"", "\"bool\"", "__TypeId__");
        assertThat(profile.types()).extracting(ShapeProfile.TypeShape::messageType)
                .containsExactlyInAnyOrder("fixture", "marketSet");
        assertThat(profile.types()).filteredOn(t -> t.messageType().equals("fixture"))
                .singleElement().satisfies(t -> {
                    assertThat(t.share()).isEqualTo(0.6);
                    assertThat(t.entityIdPath()).isEqualTo("$.fixture.id");
                    assertThat(t.skeleton().get("fixture").get("homeTeam").asString()).isEqualTo("string");
                });
        assertThat(profile.partitions()).isEqualTo(2);
        assertThat(ShapeProfile.load(out)).usingRecursiveComparison().isEqualTo(profile);
    }
}
