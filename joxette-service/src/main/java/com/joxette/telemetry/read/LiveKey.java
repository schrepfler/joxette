package com.joxette.telemetry.read;

import java.util.Map;
import java.util.TreeMap;

/** What a live poller watches. Equal keys share one poller. */
public sealed interface LiveKey {

    String label();

    record Series(String name, Map<String, String> tags, long stepSeconds) implements LiveKey {
        public Series {
            tags = Map.copyOf(tags);
        }

        @Override
        public String label() {
            return "series:" + name + (tags.isEmpty() ? "" : new TreeMap<>(tags).toString()) + "@" + stepSeconds + "s";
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
