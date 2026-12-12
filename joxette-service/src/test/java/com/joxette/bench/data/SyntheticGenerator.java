package com.joxette.bench.data;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.Utils;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Seeded synthetic messages shaped like a {@link ShapeProfile}: deterministic for (profile, seed, end), streamed
 * (nothing of the tier is held in memory), timestamps evenly spread over the tier's span ending before {@code end}.
 * Not thread-safe: consume one {@link #generate} stream of an instance at a time.
 *
 * <ul>
 *   <li>Message types follow the profile's shares exactly (a golden-ratio sequence, not independent draws).</li>
 *   <li>Each value fills its type's skeleton. A leaf whose seed values are (nearly) all distinct takes a new value
 *       per occurrence; one with at least half its occurrences distinct draws from a pool scaled by the tier's message
 *       rate over the seed's; any other leaf is drawn from a pool the size of the leaf's measured distinct
 *       values a day, so the data compresses like the real topic. The largest array of the skeleton is repeated to
 *       reach a size drawn from the type's value-size percentiles.</li>
 *   <li>The fixture id path holds an entity id. Entities come in bursts (sizes by the profile's
 *       {@code burstSizeShares}), interleaved so that a burst's next message follows within about 10 s of message time
 *       (inside the burst gap), from a pool of {@code entitiesPerDay} sliding by half a pool a day, scaled by the
 *       tier's message rate over the seed's.
 *       The key is the entity id (share {@code keyIsEntityIdShare}), the partition Kafka's default for that key.</li>
 *   <li>The indexed string and long paths draw a rank from the measured value shares ({@code topShares}, then
 *       uniform over the remaining distinct values a day). The string's vocabulary is fixed; the long is
 *       {@code 10_000_000 + rank + shift}, the shift growing by half the daily distinct count with each whole day
 *       of the tier (ids come and go: multi-day tiers keep the daily count and grow in total).</li>
 * </ul>
 */
public final class SyntheticGenerator {

    public static final String TOPIC = "feed.betgenius.fixture.v1";
    /** Disjoint id ranges: fixture ids, the indexed long's namespace, and per-message-unique longs never share values. */
    static final long ENTITY_ID_BASE = 10_000_000L;
    static final long INDEXED_LONG_BASE = 1_000_000_000L;
    static final long UNIQUE_LONG_BASE = 100_000_000_000L;
    /** A leaf with distinct/occurrences at or above this takes a new value per occurrence (guids, message ids). */
    static final double UNIQUE_RATIO = 0.9;
    /** A leaf with distinct/occurrences at or above this is message-bound: its pool grows with the tier's rate. */
    static final double SCALED_RATIO = 0.5;
    private static final double GOLDEN = 0.6180339887498949;
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private final ShapeProfile profile;
    private final long seed;
    private final Instant end;
    private final List<TypePlan> plans = new ArrayList<>();
    private final double[] cumulative;

    public SyntheticGenerator(ShapeProfile profile, long seed, Instant end) {
        this.profile = profile;
        this.seed = seed;
        this.end = end;
        double sum = profile.types().stream().mapToDouble(ShapeProfile.TypeShape::share).sum();
        cumulative = new double[profile.types().size()];
        double acc = 0;
        for (int i = 0; i < cumulative.length; i++) {
            ShapeProfile.TypeShape t = profile.types().get(i);
            acc += t.share() / sum;
            cumulative[i] = acc;
            plans.add(new TypePlan(t, profile));
        }
        cumulative[cumulative.length - 1] = 1.0;
    }

    public Stream<ConsumerRecord<String, byte[]>> generate(Tier tier) {
        return generate(tier.messages(), tier.span());
    }

    /** {@code messages} messages spread evenly over {@code span}, ending at the generator's {@code end} (custom tiers). */
    public Stream<ConsumerRecord<String, byte[]>> generate(long messages, java.time.Duration span) {
        if (messages <= 0 || span.isNegative() || span.isZero()) {
            throw new IllegalArgumentException("messages " + messages + ", span " + span);
        }
        Iterator<ConsumerRecord<String, byte[]>> it = new Run(messages, span);
        return StreamSupport.stream(Spliterators.spliterator(it, messages,
                Spliterator.ORDERED | Spliterator.SIZED | Spliterator.NONNULL | Spliterator.IMMUTABLE), false);
    }

    /** The type whose entity id path the value holds (types are told apart by their root fields). */
    public String messageTypeOf(ConsumerRecord<String, byte[]> record) {
        JsonNode v = JSON.readTree(record.value());
        String fallback = ShapeProfiler.UNMATCHED;
        for (TypePlan p : plans) {
            if (p.entityPath == null) {
                fallback = p.shape.messageType();
            } else if (JsonPaths.at(v, p.entityPath) != null) {
                return p.shape.messageType();
            }
        }
        return fallback;
    }

    /** One pass over a tier: all mutable state of a generate() call. */
    private final class Run implements Iterator<ConsumerRecord<String, byte[]>> {
        final long n;
        final long startMs;
        final long spanMs;
        final double spanDays;
        final SplittableRandom rng;
        final double weylStart;
        final long[] offsets = new long[Math.max(1, profile.partitions())];
        final long pool;
        final long[] slotEntity;
        final int[] slotLeft;
        final double[] burstCumulative;
        final StringBuilder sb = new StringBuilder(1 << 16);
        final double scale;
        final long[] unique = {0};
        long i;

        Run(long messages, java.time.Duration span) {
            n = messages;
            spanMs = span.toMillis();
            startMs = end.toEpochMilli() - spanMs;
            spanDays = spanMs / 86_400_000.0;
            rng = new SplittableRandom(seed);
            weylStart = rng.nextDouble();
            scale = profile.messagesPerDay() > 0 ? (n / spanDays) / profile.messagesPerDay() : 1;
            // The pool slides by half its size a day, so a day touches 1.5 pools: size it to give entitiesPerDay.
            pool = Math.max(1, Math.round(profile.entitiesPerDay() * scale / 1.5));
            // A slot is revisited every ~10 s of message time, well inside the burst gap, so bursts stay whole.
            double perMinute = n / (spanMs / 60_000.0);
            int slots = (int) Math.max(1, Math.round(perMinute / 6));
            slotEntity = new long[slots];
            slotLeft = new int[slots];
            double[] shares = profile.burstSizeShares() == null || profile.burstSizeShares().length == 0
                    ? new double[]{1.0} : profile.burstSizeShares();
            burstCumulative = new double[shares.length];
            double acc = 0;
            double sum = Arrays.stream(shares).sum();
            for (int k = 0; k < shares.length; k++) {
                acc += shares[k] / sum;
                burstCumulative[k] = acc;
            }
            burstCumulative[shares.length - 1] = 1.0;
        }

        @Override
        public boolean hasNext() {
            return i < n;
        }

        @Override
        public ConsumerRecord<String, byte[]> next() {
            if (i >= n) throw new NoSuchElementException();
            long ts = startMs + Math.floorDiv(i * spanMs, n);
            double u = (weylStart + i * GOLDEN) % 1.0;
            int t = 0;
            while (t < cumulative.length - 1 && u >= cumulative[t]) t++;
            TypePlan plan = plans.get(t);

            long entity = -1;
            if (plan.entityPath != null) entity = nextEntity(ts);
            String key = entity >= 0 && rng.nextDouble() < profile.keyIsEntityIdShare()
                    ? Long.toString(ENTITY_ID_BASE + entity) : token(rng.nextLong(), 12);
            int partition = Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % offsets.length;

            sb.setLength(0);
            plan.write(sb, rng, entity, (ts - startMs) / 86_400_000.0, scale, unique);
            byte[] value = sb.toString().getBytes(StandardCharsets.UTF_8);

            RecordHeaders headers = new RecordHeaders();
            for (ShapeProfile.HeaderShape h : profile.headers()) {
                if (rng.nextDouble() >= h.share()) continue;
                String v = "long".equals(h.valueType()) ? Long.toString(rng.nextLong(1_000_000_000L))
                        : token(rng.nextLong(), 16);
                headers.add(new RecordHeader(h.key(), v.getBytes(StandardCharsets.UTF_8)));
            }
            i++;
            return new ConsumerRecord<>(TOPIC, partition, offsets[partition]++, ts, TimestampType.CREATE_TIME, -1,
                    -1, key, value, headers, Optional.empty());
        }

        /** An interleaved burst: a random active slot; an exhausted slot starts a new burst for a pool entity. */
        long nextEntity(long ts) {
            int s = rng.nextInt(slotLeft.length);
            if (slotLeft[s] <= 0) {
                double days = (ts - startMs) / 86_400_000.0;
                long base = (long) Math.floor(days * pool / 2.0);
                slotEntity[s] = base + rng.nextLong(pool);
                slotLeft[s] = burstSize();
            }
            slotLeft[s]--;
            return slotEntity[s];
        }

        /** A bucket by the profile's burst size shares, then a size uniformly within it. */
        int burstSize() {
            double u = rng.nextDouble();
            int b = 0;
            while (b < burstCumulative.length - 1 && u >= burstCumulative[b]) b++;
            if (b == 0) return 1;
            int lo = (1 << (b - 1)) + 1;
            int hi = 1 << b;
            return lo + rng.nextInt(hi - lo + 1);
        }
    }

    // ---- value writing ------------------------------------------------------------------------------------------

    private static final int STRING = 0, LONG = 1, DOUBLE = 2, BOOL = 3, NULL = 4;
    private static final int NONE = 0, ENTITY = 1, ISTRING = 2, ILONG = 3;

    /** A compiled skeleton node. */
    private abstract static sealed class Gen permits Obj, Arr, Leaf {
        abstract void write(StringBuilder sb, SplittableRandom rng, long entity, TypePlan plan);
    }

    private static final class Obj extends Gen {
        final String[] names;
        final Gen[] kids;

        Obj(String[] names, Gen[] kids) {
            this.names = names;
            this.kids = kids;
        }

        @Override
        void write(StringBuilder sb, SplittableRandom rng, long entity, TypePlan plan) {
            sb.append('{');
            for (int k = 0; k < kids.length; k++) {
                if (k > 0) sb.append(',');
                sb.append(names[k]);
                kids[k].write(sb, rng, entity, plan);
            }
            sb.append('}');
        }
    }

    private static final class Arr extends Gen {
        final Gen first;   // carries the special paths ([0])
        final Gen rest;    // further elements, plain pool values
        boolean dominant;

        Arr(Gen first, Gen rest) {
            this.first = first;
            this.rest = rest;
        }

        @Override
        void write(StringBuilder sb, SplittableRandom rng, long entity, TypePlan plan) {
            sb.append('[');
            if (first != null) {
                first.write(sb, rng, entity, plan);
                int more = dominant ? plan.extraElements : 0;
                for (int k = 0; k < more; k++) {
                    sb.append(',');
                    rest.write(sb, rng, entity, plan);
                }
            }
            sb.append(']');
        }
    }

    private static final class Leaf extends Gen {
        final int kind;
        final int special;
        final long pathHash;
        final int pool;
        final int length;
        final boolean unique;
        final boolean scaled;
        final boolean indexedLongNamespace;

        /**
         * @param indexedLongNamespace a sibling of the indexed long (same path, a further array element): its values
         *                             share the indexed long's id range, as the real ids do
         */
        Leaf(int kind, int special, String path, ShapeProfile.LeafStats stats, boolean indexedLongNamespace) {
            this.kind = kind;
            this.special = special;
            this.pathHash = mix(path.hashCode() * 0x9E3779B97F4A7C15L);
            this.pool = stats == null ? 1000 : Math.max(1, stats.distinctPerDay());
            double ratio = stats == null || stats.occurrencesPerDay() <= 0 ? 0
                    : stats.distinctPerDay() / (double) stats.occurrencesPerDay();
            this.unique = (kind == STRING || kind == LONG) && ratio >= UNIQUE_RATIO;
            this.scaled = !unique && ratio >= SCALED_RATIO;
            int len = stats == null || stats.avgLength() <= 0 ? 8 : stats.avgLength();
            this.length = unique ? Math.max(12, len) : len;
            this.indexedLongNamespace = indexedLongNamespace;
        }

        @Override
        void write(StringBuilder sb, SplittableRandom rng, long entity, TypePlan plan) {
            switch (special) {
                case ENTITY -> {
                    if (kind == STRING) sb.append('"').append(ENTITY_ID_BASE + entity).append('"');
                    else sb.append(ENTITY_ID_BASE + entity);
                    return;
                }
                case ISTRING -> {
                    sb.append('"');
                    appendToken(sb, mix(pathHash ^ plan.stringField.draw(rng)), length);
                    sb.append('"');
                    return;
                }
                case ILONG -> {
                    sb.append(INDEXED_LONG_BASE + plan.longShift + plan.longField.draw(rng));
                    return;
                }
                default -> { }
            }
            long k;
            if (unique) {
                k = plan.unique[0]++;
            } else {
                k = rng.nextLong(scaled ? Math.max(1, Math.round(pool * plan.scale)) : pool);
            }
            switch (kind) {
                case STRING -> {
                    sb.append('"');
                    appendToken(sb, mix(pathHash ^ k), length);
                    sb.append('"');
                }
                case LONG -> sb.append(unique ? UNIQUE_LONG_BASE + k
                        : indexedLongNamespace ? INDEXED_LONG_BASE + plan.longShift + k : k);
                case DOUBLE -> sb.append(k / 100).append('.').append((char) ('0' + k % 100 / 10)).append((char) ('0' + k % 10));
                case BOOL -> sb.append((k & 1) == 0 ? "true" : "false");
                default -> sb.append("null");
            }
        }
    }

    /** Draws a value rank: by the measured top shares, else uniformly among the remaining distinct values. */
    private static final class FieldSampler {
        final double[] cumulative;
        final long tail;
        final long distinct;

        FieldSampler(ShapeProfile.FieldStats stats) {
            double[] top = stats.topShares();
            cumulative = new double[top.length];
            double acc = 0;
            for (int k = 0; k < top.length; k++) {
                acc += top[k];
                cumulative[k] = acc;
            }
            tail = Math.max(0, stats.distinctPerDay() - top.length);
            distinct = stats.distinctPerDay();
        }

        long draw(SplittableRandom rng) {
            double u = rng.nextDouble();
            double covered = cumulative.length == 0 ? 0 : cumulative[cumulative.length - 1];
            if (u < covered || tail == 0) {
                int lo = 0, hi = cumulative.length - 1;
                double x = tail == 0 && covered > 0 ? u * covered : u;
                while (lo < hi) {
                    int mid = (lo + hi) >>> 1;
                    if (cumulative[mid] > x) hi = mid; else lo = mid + 1;
                }
                return Math.max(0, lo);
            }
            return cumulative.length + rng.nextLong(tail);
        }
    }

    /** A message type compiled for writing: the skeleton, its size targeting and special paths. */
    private static final class TypePlan {
        final ShapeProfile.TypeShape shape;
        final List<Object> entityPath;
        final FieldSampler stringField;
        final FieldSampler longField;
        final Gen root;
        final double[] sizes;
        final int baseSize;
        final int elementSize;
        int extraElements;
        long longShift;
        double scale = 1;
        long[] unique = {0};
        final String indexedLongSiblings;

        TypePlan(ShapeProfile.TypeShape shape, ShapeProfile profile) {
            this.shape = shape;
            this.entityPath = shape.entityIdPath() == null ? null : JsonPaths.parse(shape.entityIdPath());
            this.stringField = profile.indexedString() == null ? null : new FieldSampler(profile.indexedString());
            this.longField = profile.indexedLong() == null ? null : new FieldSampler(profile.indexedLong());
            this.indexedLongSiblings = profile.indexedLong() == null ? null
                    : profile.indexedLong().path().replace("[0]", "[*]");
            List<Arr> arrays = new ArrayList<>();
            this.root = compile(shape.skeleton(), "$", "$", profile, arrays);
            this.sizes = new double[shape.valueSizePercentiles().length];
            for (int k = 0; k < sizes.length; k++) sizes[k] = shape.valueSizePercentiles()[k];
            // Size targeting: the array whose extra element is largest grows; sizes measured with a fixed seed.
            StringBuilder sb = new StringBuilder();
            Arr best = null;
            int bestSize = 0;
            for (Arr a : arrays) {
                if (a.rest == null) continue;
                sb.setLength(0);
                a.rest.write(sb, new SplittableRandom(1), 0, this);
                if (sb.length() + 1 > bestSize) {      // + the comma
                    bestSize = sb.length() + 1;
                    best = a;
                }
            }
            if (best != null) best.dominant = true;
            extraElements = 0;
            sb.setLength(0);
            root.write(sb, new SplittableRandom(1), 0, this);
            baseSize = sb.length();
            elementSize = Math.max(1, bestSize);   // 1 when the type has no array: sizes then stay at the base
            unique = new long[]{0};                // the estimates above used a scratch counter
        }

        void write(StringBuilder sb, SplittableRandom rng, long entity, double days, double scale, long[] unique) {
            this.scale = scale;
            this.unique = unique;
            longShift = longField == null ? 0 : (long) Math.floor(days) * (longField.distinct / 2);
            double target = targetSize(rng.nextDouble());
            extraElements = target > baseSize ? (int) Math.round((target - baseSize) / elementSize) : 0;
            root.write(sb, rng, entity, this);
        }

        /** Linear interpolation between the size percentiles. */
        double targetSize(double u) {
            if (sizes.length == 0) return 0;
            double p = u * 100;
            double[] ps = ShapeProfile.SIZE_PERCENTILES;
            for (int k = 1; k < ps.length && k < sizes.length; k++) {
                if (p <= ps[k]) {
                    double f = (p - ps[k - 1]) / (ps[k] - ps[k - 1]);
                    return sizes[k - 1] + f * (sizes[k] - sizes[k - 1]);
                }
            }
            return sizes[sizes.length - 1];
        }

        /**
         * @param specialPath the path with first array elements as {@code [0]}, null inside further elements (no
         *                    special values there)
         * @param starPath    the path with every array as {@code [*]}, the key of the leaf statistics
         */
        private Gen compile(JsonNode skel, String specialPath, String starPath, ShapeProfile profile, List<Arr> arrays) {
            if (skel.isObject()) {
                List<String> names = new ArrayList<>();
                List<Gen> kids = new ArrayList<>();
                for (Map.Entry<String, JsonNode> e : skel.properties()) {
                    names.add(JSON.writeValueAsString(e.getKey()) + ":");
                    kids.add(compile(e.getValue(), specialPath == null ? null : specialPath + "." + e.getKey(),
                            starPath + "." + e.getKey(), profile, arrays));
                }
                return new Obj(names.toArray(String[]::new), kids.toArray(Gen[]::new));
            }
            if (skel.isArray()) {
                if (skel.isEmpty()) return new Arr(null, null);
                Gen first = compile(skel.get(0), specialPath == null ? null : specialPath + "[0]", starPath + "[*]",
                        profile, arrays);
                Gen rest = compile(skel.get(0), null, starPath + "[*]", profile, new ArrayList<>());
                Arr a = new Arr(first, rest);
                if (specialPath != null) arrays.add(a);
                return a;
            }
            int kind = switch (skel.asString()) {
                case "string" -> STRING;
                case "long" -> LONG;
                case "double" -> DOUBLE;
                case "bool" -> BOOL;
                default -> NULL;
            };
            int special = NONE;
            if (specialPath != null) {
                if (specialPath.equals(shape.entityIdPath())) special = ENTITY;
                else if (profile.indexedString() != null && specialPath.equals(profile.indexedString().path())) special = ISTRING;
                else if (profile.indexedLong() != null && specialPath.equals(profile.indexedLong().path())) special = ILONG;
            }
            return new Leaf(kind, special, starPath, profile.leaves().get(starPath),
                    special == NONE && starPath.equals(indexedLongSiblings));
        }
    }

    private static final char[] ALPHABET = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789".toCharArray();

    private static void appendToken(StringBuilder sb, long h, int length) {
        long x = h;
        for (int k = 0; k < length; k++) {
            if (k % 8 == 0 && k > 0) x = mix(x + k);
            sb.append(ALPHABET[(int) ((x >>> ((k % 8) * 6)) & 63) % ALPHABET.length]);
        }
    }

    private static String token(long h, int length) {
        StringBuilder sb = new StringBuilder(length);
        appendToken(sb, mix(h), length);
        return sb.toString();
    }

    /** SplitMix64's finalizer. */
    static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }
}
