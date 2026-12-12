package com.joxette.bench.query;

import com.joxette.bench.LatencyProfile;
import com.joxette.bench.lake.Layout;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * One measured case (spec 6.5): layout × dataset × state × profile × query × filter × frequency × window.
 * {@code frequency} is null exactly when {@code filter} is {@link FilterKind#NONE}.
 */
public record BenchCase(Layout layout, String dataset, String state, LatencyProfile profile, QueryKind kind,
                        FilterKind filter, Frequency frequency, Window window) {

    /** The timeline statements measured (spec 6.2). */
    public enum QueryKind { DENSITY, VALUES, EVENTS_FIRST, EVENTS_NEXT }

    /** The filters (spec 6.2): none, {@code only} an entity, the indexed string or long, {@code hide} the string. */
    public enum FilterKind {
        NONE, ONLY_ENTITY, ONLY_STRING, ONLY_LONG, HIDE_STRING;

        /** The filter whose value this one uses: {@code hide} takes the {@code only} string value (the control). */
        public FilterKind valueKind() {
            return this == HIDE_STRING ? ONLY_STRING : this;
        }
    }

    /** The target share of the window's rows a filter value is picked at (spec 6.2, 6.3). */
    public enum Frequency {
        RARE(0.0001), MEDIUM(0.01), COMMON(0.20);

        private final double share;

        Frequency(double share) {
            this.share = share;
        }

        public double share() {
            return share;
        }
    }

    /** The windows, each ending at the dataset's newest timestamp (spec 6.2). */
    public enum Window {
        M15(Duration.ofMinutes(15)), H6(Duration.ofHours(6)), D7(Duration.ofDays(7));

        private final Duration span;

        Window(Duration span) {
            this.span = span;
        }

        public Duration span() {
            return span;
        }

        /** The exclusive end: just after {@code newest}, so the newest message is in the window. */
        public Instant to(Instant newest) {
            return newest.plusMillis(1);
        }

        public Instant from(Instant newest) {
            return to(newest).minus(span);
        }
    }

    public BenchCase {
        Objects.requireNonNull(layout, "layout");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(filter, "filter");
        Objects.requireNonNull(window, "window");
        if ((filter == FilterKind.NONE) != (frequency == null)) {
            throw new IllegalArgumentException("frequency must be null exactly for FilterKind.NONE: " + filter + "/" + frequency);
        }
    }

    public BenchCase withLayout(Layout l) {
        return new BenchCase(l, dataset, state, profile, kind, filter, frequency, window);
    }

    public BenchCase withKind(QueryKind k) {
        return new BenchCase(layout, dataset, state, profile, k, filter, frequency, window);
    }

    /**
     * What the answer depends on: dataset, query, filter, frequency, window. Not the layout, state or profile: every
     * layout, both states and every profile must give L0's answer.
     */
    public String referenceKey() {
        return dataset + "|" + kind + "|" + filter + "|" + frequency + "|" + window;
    }
}
