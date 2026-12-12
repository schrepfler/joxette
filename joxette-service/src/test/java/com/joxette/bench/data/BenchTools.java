package com.joxette.bench.data;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Command line for the benchmark's data steps (run on the test classpath):
 * <pre>
 *   export     &lt;joxetteBase&gt; &lt;topic&gt; &lt;hours&gt; &lt;out.ndjson under target/bench-data/&gt;
 *   profile    &lt;seed.ndjson&gt; &lt;entityType&gt; &lt;out.json&gt;
 *   candidates &lt;seed.ndjson&gt;          indexed-field candidates: path, type, present share, distinct a day
 *   generate   &lt;profile.json&gt; &lt;tier&gt; &lt;seed&gt;   counts records and bytes, times the generator
 *   compare    &lt;profile.json&gt; &lt;tier&gt; &lt;seed&gt;   profiles the generated stream, prints it beside the input profile
 * </pre>
 * Output names paths, types and statistics only, never message values.
 */
public final class BenchTools {

    private BenchTools() {}

    public static void main(String[] args) {
        switch (args.length == 0 ? "" : args[0]) {
            case "export" -> {
                Instant to = Instant.now();
                Path out = SeedExporter.export(URI.create(args[1]), args[2],
                        to.minus(Duration.ofHours(Long.parseLong(args[3]))), to, Path.of(args[4]));
                System.out.println("exported " + out);
            }
            case "profile" -> {
                ShapeProfile p = ShapeProfiler.derive(Path.of(args[1]), args[2]);
                p.save(Path.of(args[3]));
                System.out.println("types " + p.types().size() + ", partitions " + p.partitions()
                        + ", indexedString " + p.indexedString() + ", indexedLong " + p.indexedLong());
            }
            case "candidates" -> {
                ShapeProfiler.Analysis a = ShapeProfiler.analyze(Path.of(args[1]), FixtureIndex.load());
                System.out.println("messages " + a.total + ", span days " + a.spanDays());
                for (ShapeProfiler.Candidate c : a.candidates()) {
                    System.out.printf("%-8s present=%.4f distinct/day=%d%s  %s%n", c.type(), c.presentShare(),
                            c.distinctPerDay(), c.capped() ? "+" : "", c.path());
                }
                System.out.println("auto string: " + a.autoPick("string"));
                System.out.println("auto long:   " + a.autoPick("long"));
            }
            case "generate" -> {
                ShapeProfile p = ShapeProfile.load(Path.of(args[1]));
                Tier tier = Tier.valueOf(args[2]);
                AtomicLong bytes = new AtomicLong();
                long t0 = System.nanoTime();
                AtomicLong n = new AtomicLong();
                new SyntheticGenerator(p, Long.parseLong(args[3]), Instant.parse("2026-12-11T00:00:00Z"))
                        .generate(tier).forEach(r -> {
                            n.incrementAndGet();
                            bytes.addAndGet(r.value().length);
                        });
                System.out.printf("%s: %d records, %d MB values, %.1f s%n", tier, n.get(), bytes.get() >> 20,
                        (System.nanoTime() - t0) / 1e9);
            }
            case "compare" -> {
                ShapeProfile p = ShapeProfile.load(Path.of(args[1]));
                ShapeProfiler.Analysis a = new ShapeProfiler.Analysis(FixtureIndex.load());
                new SyntheticGenerator(p, Long.parseLong(args[3]), Instant.parse("2026-12-11T00:00:00Z"))
                        .generate(Tier.valueOf(args[2])).forEach(a::add);
                ShapeProfile g = a.profile();
                for (ShapeProfile.TypeShape t : p.types()) {
                    ShapeProfile.TypeShape u = g.types().stream().filter(x -> x.messageType().equals(t.messageType()))
                            .findFirst().orElse(null);
                    System.out.printf("%-22s share %.4f / %.4f  sizes %s / %s%n", t.messageType(), t.share(),
                            u == null ? 0 : u.share(), Arrays.toString(t.valueSizePercentiles()),
                            u == null ? "-" : Arrays.toString(u.valueSizePercentiles()));
                }
                System.out.printf("burst mean %.3f / %.3f, std %.3f / %.3f%n", p.entityBurstMean(), g.entityBurstMean(),
                        p.entityBurstStdDev(), g.entityBurstStdDev());
                System.out.printf("entities/day %d / %d, active/min %.1f / %.1f, messages/day %.0f / %.0f%n",
                        p.entitiesPerDay(), g.entitiesPerDay(), p.activeEntitiesPerMinute(), g.activeEntitiesPerMinute(),
                        p.messagesPerDay(), g.messagesPerDay());
                // Message-bound leaves (at least half their occurrences distinct): distinct a day should scale with the rate.
                p.leaves().forEach((path, l) -> {
                    ShapeProfile.LeafStats m = g.leaves().get(path);
                    if (l.occurrencesPerDay() >= 1000 && l.distinctPerDay() >= 0.5 * l.occurrencesPerDay() && m != null) {
                        System.out.printf("leaf %s distinct/day %d / %d%s (occurrences/day %d / %d)%n", path,
                                l.distinctPerDay(), m.distinctPerDay(),
                                m.distinctPerDay() >= ShapeProfiler.DISTINCT_CAP ? "+ (cap)" : "",
                                l.occurrencesPerDay(), m.occurrencesPerDay());
                    }
                });
                for (ShapeProfile.FieldStats[] f : new ShapeProfile.FieldStats[][]{
                        {p.indexedString(), g.indexedString()}, {p.indexedLong(), g.indexedLong()}}) {
                    System.out.printf("%s present %.4f / %.4f distinct/day %d / %d top %s / %s%n", f[0].path(),
                            f[0].presentShare(), f[1].presentShare(), f[0].distinctPerDay(), f[1].distinctPerDay(),
                            Arrays.toString(Arrays.copyOf(f[0].topShares(), 4)),
                            Arrays.toString(Arrays.copyOf(f[1].topShares(), 4)));
                }
            }
            default -> {
                System.err.println("usage: export|profile|candidates|generate … (see BenchTools javadoc)");
                System.exit(2);
            }
        }
    }
}
