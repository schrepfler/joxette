package com.joxette.telemetry.read;

import java.util.Map;
import java.util.TreeMap;

/** What a live poller watches. Equal keys share one poller. */
public sealed interface LiveKey {

    String label();

    record Series(String name, Map<String, String> tags, long stepSeconds, MetricSeriesQuery.SeriesAgg agg)
            implements LiveKey {
        public Series {
            tags = Map.copyOf(tags);
            if (agg == null) agg = MetricSeriesQuery.SeriesAgg.AVG;
        }

        public Series(String name, Map<String, String> tags, long stepSeconds) {
            this(name, tags, stepSeconds, MetricSeriesQuery.SeriesAgg.AVG);
        }

        @Override
        public String label() {
            return "series:" + name + (tags.isEmpty() ? "" : new TreeMap<>(tags).toString()) + "@" + stepSeconds + "s/" + agg.wire();
        }
    }

    record Flow() implements LiveKey {
        @Override
        public String label() {
            return "flow";
        }
    }

    Flow FLOW = new Flow();
}
