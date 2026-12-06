package com.joxette.telemetry.read;

/** {@code kind} is "instance", "topic" or "table"; {@code id} is "<kind>:<label>". */
public record FlowNode(String id, String kind, String label) {}
