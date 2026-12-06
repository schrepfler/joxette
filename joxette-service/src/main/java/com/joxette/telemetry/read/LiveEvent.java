package com.joxette.telemetry.read;

/** What a hub poller sends; {@link MultiplexedStream} (metrics) and {@link SseLiveSubscriber} (flow) map each to SSE. */
public sealed interface LiveEvent {
    record Bucket(SeriesBucket bucket) implements LiveEvent {}
    record Flow(FlowGraph graph) implements LiveEvent {}
    record Unavailable(String detail) implements LiveEvent {}
    record Available() implements LiveEvent {}
    record Heartbeat() implements LiveEvent {}

    Available AVAILABLE = new Available();
    Heartbeat HEARTBEAT = new Heartbeat();
}
