# Roadmap

Things we decided to do later, with why and what they build on. Open items of the SOL stream editor are in
`docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`.

## Schema registries as a source of field hints

**Status:** later (decided 2026-12-22). Field hints in the SOL editor come from sampled messages and the metadata index
only; Joxette doesn't depend on a schema registry.

**What it would add:** what a sample can't show: rare fields, required or optional, allowed values (enums),
descriptions, and fields of events that weren't recorded yet.

**How it would fit:** an optional second source (Confluent Schema Registry or Apicurio; JSON Schema first) merged into the
same hints, with the source shown. Everything keeps working without one. Reading Avro or Protobuf messages is a
separate, larger step: recording stores bytes as they are, but SOL, routing and the index only read JSON.

**Look at it again when:** topics with registered schemas are recorded, or sampled hints miss fields people need.
