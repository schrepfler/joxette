package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;

public record FlowGraph(Instant from, Instant to, List<FlowNode> nodes, List<FlowEdge> edges) {

    /** Same nodes and edges, ignoring the window: what decides whether a live push is needed. */
    public boolean sameContent(FlowGraph other) {
        return other != null && nodes.equals(other.nodes) && edges.equals(other.edges);
    }
}
