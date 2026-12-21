package com.sol;

import com.sol.engine.SolEngine;
import com.sol.engine.SolResult;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.parser.SolParser;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Shared builders for SOL tests. */
public final class SolFixtures {

    private SolFixtures() {}

    /**
     * Builds a sequence from {@code "a@0 b@60 c@180"}: event name, then seconds since the epoch.
     */
    public static Sequence events(String spec) {
        List<Event> out = new ArrayList<>();
        for (String part : spec.trim().split("\\s+")) {
            String[] p = part.split("@");
            out.add(new Event(p[0], Instant.ofEpochSecond(Long.parseLong(p[1]))));
        }
        return new Sequence("s", out);
    }

    public static SolResult run(String query, Sequence seq) {
        return SolEngine.execute(SolParser.parse(query), seq);
    }

    public static List<Object> dims(SolResult r, String dim) {
        return r.sequence().events().stream().map(e -> e.dim(dim)).toList();
    }

    public static List<String> names(SolResult r) {
        return r.sequence().events().stream().map(Event::name).toList();
    }

    public static List<String> nullReasons(SolResult r) {
        return r.unexpectedNulls().stream().map(SolResult.UnexpectedNull::reason).toList();
    }

    public static Duration s(long seconds) {
        return Duration.ofSeconds(seconds);
    }
}
