# SOL preview: batched sequence loading — design

Status: decisions taken 2026-12-21 (see "Decisions"); plan next.
Context: gap 1 in `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`
("Gap analysis against Motif").

## Why

The stream editor runs the SOL preview on every edit (Autoquery). On real data it takes
~12 s for 100 sequences and 78 s or more for 500, so live preview doesn't work. Stack samples put 18
of 20 in DuckDB: `SolMatchService.matchAcrossEntities` loads one entity per query through
`StreamSequenceLoader.load` → `EntityReplayService.queryEntityEvents`, one after another,
on the shared connection under `synchronized (duckDB)`, reading every column including
`kafka_value` (2–5 MB per entity here). The SOL engine is a few milliseconds.

## Measurements

Read-only copy of the local catalog, rustfs on localhost (no added latency), `entity_fixture`:
739k rows, 863 MB, 5364 entities, 256 buckets. Query `match Cov(coverage) >> Mid()* >>
Fix(fixture)` / `filter MATCHED`.

JDBC prototype (duckdb_jdbc 2.0.1, one query ordered by entity, rows grouped into
sequences in Java, `SolEngine.execute` per sequence), warm:

| Scan | Events | Load | Engine | Matched | Today |
|---|---|---|---|---|---|
| first 100 ids | 14,947 | 0.21 s | 2 ms | 24 | ~12 s, 24 |
| first 500 ids | 98,296 | 0.37 s | 17 ms | 53 | 78 s+, 53 |
| all 5364 | 738,791 | 1.4 s | 98 ms | 664 | — |
| first 100 ids, values only | 110 MB | 0.36 s | — | — | — |

The first query in a fresh process pays a one-off ~2.3 s (file metadata). The matched counts
equal the service's, and 664 equals a SQL prefilter (`coverage` before a later `fixture`).

Metadata index (`metadata.fields.*`, VARIANT): one field over the whole table 0.29 s warm
against 0.65 s decoding the JSON, half the CPU; but it covers fewer rows (613,567 against
615,438 values), so it can only be read the way the timeline reads it (split by stamp).

## Goals

- Preview of 500 sequences in well under a second when the data is warm; whole-type scans
  possible.
- Preview and replay keep loading through the same function and see exactly the same
  events (spec anti-goal: they never disagree).
- Editing only the SOL text doesn't reload the data.

## Non-goals

- Compiling SOL to SQL.
- Changing the replay's scheduling or sending.

## Approaches

1. **Batch, narrow, own connection (recommended).** One query per page of entities (or the
   whole window), ordered by entity then the replay order; the rows hold what SOL needs:
   name (`message_type`, else topic), timestamps, positions (topic, partition, offset,
   `recorded_at`), key, plus the payload fields the program reads. Rows are grouped per
   entity in Java while streaming. Values are fetched for the shown examples only.
   Runs on a per-request `duplicate()` connection with a timeout, like the timeline reads.
2. **Batch, wide.** The same query with `kafka_value` for every row, decoded as today.
   Simpler and exact for every query, 2–3× slower and memory-heavy (110 MB per 100
   entities here).
3. **Cache only.** Keep per-entity loading and cache the sequences. First run still takes
   12–80 s; doesn't solve the problem.

## Design (approach 1)

- **One loader, two shapes.** `StreamSequenceLoader` gains a batched method
  `loadMany(entityType, ids | window, options, fields)` returning sequences in entity
  order; `load` becomes the one-entity case of it, so the replay and the preview share
  the query (same filters, `messageTypes`, window, dedup on `(topic, partition, offset)`,
  ordering `kafka_timestamp, recorded_at, topic, partition, offset`).
- **Which payload fields.** Walk the bound program for dimension references
  (`event.dim`, `Tag.dim`, `SEQ.dim`, functions over them). If a referenced dimension is a
  payload field, read it with `json_extract` on `kafka_value` (or through the index, below);
  if the program needs the whole payload (`value_raw`, or a reference we can't resolve
  statically), fall back to approach 2 for that run. Reserved dims keep winning, as in
  `EntityRecordAdapter`.
- **Examples.** After matching, fetch full records (values, headers) for the example rows
  only (≤ `exampleLimit`, one query).
- **Paging.** Pages of 100 entities by id in the window (keyset on `entity_id`), from the
  batched query's own entity list rather than `known_entities`; see Decisions 1. A random
  sample (Shuffle) can come later.
- **Cache.** Key: (entity type, window, message types, sample size and seed, field set,
  table snapshot id). Value: the loaded sequences. Bounded by an estimated byte size,
  short TTL. An edit that changes only the SOL text and not the field set reuses it. The
  snapshot id in the key handles new recordings and GDPR deletions.
- **Index (first version, Decisions 3).** Indexed fields are SOL fields named `ix_<name>`,
  read from the index where the row's stamp allows and computed from the payload elsewhere.
- **Prefilter (optional, step 3).** From the pattern, the event names every match must
  contain, in order; entities failing it are counted as unmatched without being loaded.
  Only when the query reports nothing that needs unmatched sequences (the sequence model
  and sunburst do), so probably only for the replay's session scan, not the preview.

## Decisions (2026-12-21)

1. **Pages, not a whole scan.** The preview scans the first 100 entities by id, and the
   user loads the next 100 on demand ("Load next 100" in the status line; the status line
   says "100 of 5364 entities"). Loaded pages stay in the cache, so page 2 loads only its
   own 100 entities and the result (counts, model, sunburst, examples) is recomputed over
   every loaded page; the engine part costs milliseconds. Changing the SOL text keeps the
   loaded pages; changing the window, message types or entity type starts again at page 1.
   The entity total comes from the window's distinct entity count (one cheap query).
2. **Narrow first, payloads where needed.** The first pass reads names, timestamps,
   positions and the referenced fields (from the index where it can). A program that needs
   whole payloads takes the full-payload path for those entities; values for the shown
   examples are always fetched in full. Accepted as the slower path.
3. **Index in the first version, as SOL fields.** SOL reads payload fields by top-level key
   only, and indexed fields come from nested paths, so the index is exposed as new SOL
   fields: every indexed field of the entity type's source topics is readable as
   `ix_<name>` (e.g. `Fix.ix_marketSetFixtureId`, `filter any(SEQ.ix_retry > 0)`), in the
   preview and the replay alike, and offered in autocomplete. Values come from
   `metadata.fields.<name>` on rows whose stamp carries today's definition of the field and
   nothing was skipped, and from `FieldExtractor` on every other row, so results never
   depend on the index (`joxette.index.read-enabled=false` computes them all). Precedence:
   reserved dims > `ix_` dims > payload keys; an `ix_` name no source topic defines is an
   absent dim. (User ruling 2026-12-21.)

## Risks / open points

- Real S3 latency: one parallel scan should hide most of it; to measure.
- Interpretation to confirm: decision 2 was given as "we get the message count from the
  index and then it's easy to enrich or filter based on full scan", read here as "narrow
  pass first, full payloads only where the program or the examples need them".

## Testing

- Equivalence test: for a fixture set of entities and queries (with and without payload
  fields, with `messageTypes`, window, duplicates), `loadMany` returns the same events in
  the same order as N calls to `load`, and `sol-examples` returns the same result.
- Index split test as `MetadataIndexReadExactnessTest` for the SOL path.
- Timing guard in the benchmark doc, not a unit test.
