package com.joxette.bench.data;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class SyntheticGeneratorTest {

    static final Instant END = Instant.parse("2026-12-11T00:00:00Z");
    static final ObjectMapper JSON = JsonMapper.builder().build();

    /** A hand-built profile (no export needed) and the committed one. */
    static Stream<Arguments> profiles() throws URISyntaxException {
        return Stream.of(
                Arguments.of("hand-built", handBuilt()),
                Arguments.of("committed", ShapeProfile.load(Path.of(
                        SyntheticGeneratorTest.class.getClassLoader().getResource(ShapeProfile.RESOURCE).toURI()))));
    }

    static ShapeProfile handBuilt() {
        int[] sizes = {200, 300, 400, 600, 900, 1500, 4000, 9000};
        return new ShapeProfile(List.of(
                new ShapeProfile.TypeShape("fixture", 0.6, JSON.readTree(
                        "{\"fixture\":{\"id\":\"long\",\"guid\":\"string\",\"status\":\"string\",\"tags\":[{\"n\":\"string\",\"v\":\"double\"}]}}"),
                        sizes, "$.fixture.id"),
                new ShapeProfile.TypeShape("marketSet", 0.3, JSON.readTree(
                        "{\"marketSet\":{\"fixtureId\":\"long\",\"markets\":[{\"id\":\"long\",\"open\":\"bool\"}]}}"),
                        sizes, "$.marketSet.fixtureId"),
                new ShapeProfile.TypeShape("unmatched", 0.1, JSON.readTree("{\"other\":\"string\"}"), sizes, null)),
                4, 5.0, 3.0, new double[]{0.5, 0.2, 0.1, 0.1, 0.1}, 200, 50_000, 12, 1.0,
                List.of(new ShapeProfile.HeaderShape("__TypeId__", "string", 1.0)),
                new ShapeProfile.FieldStats("$.fixture.status", "string", 0.6, 20,
                        new double[]{0.4, 0.2, 0.1, 0.1, 0.05, 0.05, 0.03, 0.03, 0.02, 0.02}),
                new ShapeProfile.FieldStats("$.marketSet.markets[0].id", "long", 0.3, 30_000, new double[]{0.001}),
                Map.of("$.fixture.status", new ShapeProfile.LeafStats(20, 8, 144_000),
                        "$.fixture.guid", new ShapeProfile.LeafStats(144_000, 36, 144_000)), "hand-built");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("profiles")
    void sameSeedSameStream(String name, ShapeProfile profile) {
        List<String> a = new SyntheticGenerator(profile, 42, END).generate(Tier.S1).limit(10_000).map(SyntheticGeneratorTest::fingerprint).toList();
        List<String> b = new SyntheticGenerator(profile, 42, END).generate(Tier.S1).limit(10_000).map(SyntheticGeneratorTest::fingerprint).toList();
        List<String> other = new SyntheticGenerator(profile, 43, END).generate(Tier.S1).limit(10_000).map(SyntheticGeneratorTest::fingerprint).toList();
        assertThat(a).hasSize(10_000).isEqualTo(b);
        assertThat(other).isNotEqualTo(a);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("profiles")
    void typeSharesFollowTheProfile(String name, ShapeProfile profile) {
        Map<String, Integer> counts = new HashMap<>();
        SyntheticGenerator generator = new SyntheticGenerator(profile, 42, END);
        generator.generate(Tier.S0).forEach(r -> counts.merge(generator.messageTypeOf(r), 1, Integer::sum));
        long total = counts.values().stream().mapToLong(Integer::longValue).sum();   // not peek+count: SIZED skips peek
        assertThat(total).isEqualTo(Tier.S0.messages());
        for (ShapeProfile.TypeShape t : profile.types()) {
            double share = counts.getOrDefault(t.messageType(), 0) / (double) total;
            assertThat(share).as(t.messageType()).isCloseTo(t.share(), within(0.01));
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("profiles")
    void timestampsSpanTheTierEndingAtEnd(String name, ShapeProfile profile) {
        long start = END.minus(Tier.S0.span()).toEpochMilli();
        long[] min = {Long.MAX_VALUE};
        long[] max = {Long.MIN_VALUE};
        long[] lastOffset = new long[profile.partitions()];
        Arrays.fill(lastOffset, -1);
        new SyntheticGenerator(profile, 42, END).generate(Tier.S0).forEach(r -> {
            min[0] = Math.min(min[0], r.timestamp());
            max[0] = Math.max(max[0], r.timestamp());
            assertThat(r.partition()).isBetween(0, profile.partitions() - 1);
            assertThat(r.offset()).isGreaterThan(lastOffset[r.partition()]);
            lastOffset[r.partition()] = r.offset();
            assertThat(r.topic()).isEqualTo("feed.betgenius.fixture.v1");
        });
        assertThat(min[0]).isGreaterThanOrEqualTo(start);
        assertThat(max[0]).isLessThanOrEqualTo(END.toEpochMilli());
        assertThat(max[0] - min[0]).isGreaterThan(Tier.S0.span().toMillis() * 9 / 10);
    }

    /** A leaf unique per message in the seed stays unique, though the tier's rate is higher than the seed's. */
    @ParameterizedTest(name = "{0} {1}")
    @CsvSource({"hand-built, $.fixture.guid", "committed, $.header.messageGuid"})
    void perMessageUniqueLeafStaysUnique(String name, String path) throws URISyntaxException {
        ShapeProfile profile = (ShapeProfile) profiles().map(Arguments::get).filter(a -> a[0].equals(name))
                .findFirst().orElseThrow()[1];
        List<Object> segments = JsonPaths.parse(path);
        Set<String> seen = new HashSet<>();
        long[] carriers = {0};
        new SyntheticGenerator(profile, 42, END).generate(Tier.S0).forEach(r -> {
            JsonNode v = JsonPaths.at(JSON.readTree(r.value()), segments);
            if (v == null) return;
            carriers[0]++;
            assertThat(seen.add(v.asString())).as("repeated %s", path).isTrue();
        });
        assertThat(carriers[0]).isPositive();
    }

    /** Fixture ids and the indexed long (with its sibling array elements) never share a value. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("profiles")
    void fixtureIdsAndIndexedLongsAreDisjoint(String name, ShapeProfile profile) {
        Set<Long> fixtureIds = new HashSet<>();
        Set<Long> indexedLongs = new HashSet<>();
        String siblings = profile.indexedLong().path().replace("[0]", "[*]");
        int star = siblings.indexOf("[*]");
        List<Object> arrayPath = JsonPaths.parse(siblings.substring(0, star));
        List<Object> inElement = JsonPaths.parse("$" + siblings.substring(star + 3));
        new SyntheticGenerator(profile, 42, END).generate(Tier.S0).forEach(r -> {
            JsonNode v = JSON.readTree(r.value());
            for (ShapeProfile.TypeShape t : profile.types()) {
                if (t.entityIdPath() == null) continue;
                JsonNode id = JsonPaths.at(v, JsonPaths.parse(t.entityIdPath()));
                if (id != null) fixtureIds.add(Long.parseLong(id.asString()));
            }
            JsonNode arr = JsonPaths.at(v, arrayPath);
            if (arr != null) {
                for (JsonNode e : arr) {
                    JsonNode x = JsonPaths.at(e, inElement);
                    if (x != null) indexedLongs.add(x.asLong());
                }
            }
        });
        assertThat(fixtureIds).isNotEmpty();
        assertThat(indexedLongs).hasSizeGreaterThan(1).doesNotContainAnyElementsOf(fixtureIds);
    }

    static String fingerprint(ConsumerRecord<String, byte[]> r) {
        return r.key() + "|" + Arrays.hashCode(r.value()) + "|" + r.value().length + "|" + r.timestamp() + "|"
                + r.partition() + "|" + r.offset();
    }
}
