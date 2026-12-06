package com.joxette.telemetry.read;

/**
 * {@code id} is "<source>-><target>". {@code recordsPerSec} is the write rate for an
 * instance→topic edge and null for topic→table edges (spans give the edge, not its rate).
 */
public record FlowEdge(String id, String source, String target, Double recordsPerSec) {}
