package com.joxette.streams;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.sol.parser.SolProgram;
import com.sol.parser.SolProgram.ParamDecl;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Duration;
import java.util.List;

/** One {@code param} declaration of a SOL query as the API returns it. */
@Schema(description = "One `param` declaration of a SOL query")
public record SolParam(

        @Schema(description = "Parameter name, the key in a request's `params`", example = "cap")
        String name,

        @Schema(description = "Type a value must have",
                allowableValues = {"duration", "integer", "number", "string", "boolean"})
        String type,

        @Schema(description = "Declared default; a duration is SOL text of exactly the same value", example = "5min")
        @JsonProperty("default")
        Object defaultValue
) {

    private static final long[] UNIT_MS = {604_800_000, 86_400_000, 3_600_000, 60_000, 1_000};
    private static final String[] UNITS = {"w", "d", "h", "min", "s"};

    /** The program's declarations, in order. */
    public static List<SolParam> of(SolProgram program) {
        return of(program.params());
    }

    public static List<SolParam> of(List<ParamDecl> declared) {
        return declared.stream().map(p -> new SolParam(p.name(), p.type(),
                p.defaultValue() instanceof Duration d ? durationText(d) : p.defaultValue())).toList();
    }

    /**
     * SOL text of a parsed duration: a whole number of the largest unit that divides it, never a decimal, since the
     * parser multiplies decimals in floating point and cuts them to milliseconds. A parsed duration is always whole
     * milliseconds, so nothing is lost here.
     */
    private static String durationText(Duration d) {
        long ms = d.toMillis();
        if (ms == 0) return "0s";
        for (int i = 0; i < UNITS.length; i++) {
            if (ms % UNIT_MS[i] == 0) return ms / UNIT_MS[i] + UNITS[i];
        }
        return ms + "ms";
    }
}
