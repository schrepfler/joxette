# Metadata index

Spec: `docs/superpowers/specs/2026-12-07-metadata-index-design.md`.

## Release A (this release)

### Ordered entity matchers

- `entity_source_matchers` has an explicit `ordinal` (0-based, dense). Matchers of a (type, topic) run in ordinal order;
  the first that yields an id wins. The upgrade keeps today's order (by `id`) and every `id`.
- `messageType` is optional (a label only). Without one, the entity row's `message_type` is the general row's label.
- New: `PUT /v1/entities/{type}/sources/{topic}/matchers` (replace the ordered list, also reorders),
  `POST …/matchers` with optional `position`, `PATCH …/matchers/{id}`, `DELETE …/matchers/{id}`.
- `PUT …/matchers` with `[]` removes every matcher of the pair (the source mapping itself stays).
- Limits: at most 32 matchers per (type, topic); an exact duplicate (same source and expression) is a 400.

### Response and validation changes

- `GET /v1/entities/{type}/sources` (and every matcher response) adds `id` and `ordinal` to each matcher. A null
  `messageType` or `idExpression` is now **omitted** from the JSON instead of being returned as `null`; clients must
  treat a missing field as null.
- `POST /v1/entities/{type}/sources` keeps repeated labels as separate matchers (it used to merge them) and returns 400
  for an exact duplicate, a value/header matcher without an expression, or more than 32 matchers.
- `POST …/matchers` no longer requires `messageType`; `idSource` is required (`key`, `value` or `header`; anything else
  is a 400, it used to be a 500).
- `PUT …/matchers` validates the whole list it is given. A pair that still holds exact duplicates stored before this
  release (same source and expression twice) answers **400** to a `PUT` of its list as stored, including a pure
  reorder, until the duplicates are removed. The 400 detail names both colliding entries by list index, id and label,
  for example `duplicate matcher (value $.id): [0] (id 3, messageType 'a') and [2] (id 5, messageType 'b') are the
  same; the second can never win, remove one`. Drop one of them from the `PUT` body, or `DELETE …/matchers/{id}` it
  first. Single-matcher writes (`POST`, `PATCH`, `DELETE`) still work on such a pair; only the changed matcher is
  checked against the others, and one WARN per pair is logged.
- Bootstrap YAML is only seeded into a (type, topic) pair that has no matchers yet; it is no longer merged into an
  existing list.

### Startup VARIANT probe

At startup a probe attaches a throwaway DuckLake catalog in a temp directory (never the real catalog), writes two
`from_json` objects and reads the per-member stats, which `/health` reports as `index.variantSupported` and
`index.variantShredding`. `java.io.tmpdir` must be writable for the probe. If the temp directory cannot be created or
the throwaway ATTACH fails, that says nothing against VARIANT: new cassette tables keep `VARIANT`,
`variantShredding` is reported false and a WARN names the cause. Only a failure of the VARIANT checks themselves
falls back to `JSON`.

### Indexed fields (API only in release A; nothing is written until `joxette.index.enabled`)

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/topics/{topic}/index` | Effective plan: `{enabled, stamp, fields, entities: [{type, matchers}], variantShredding}` |
| `PUT` | `/v1/topics/{topic}/index/fields` | Replace the ordered field list |
| `POST` | `/v1/topics/{topic}/index/fields` | Add one field (`position` optional) |
| `PATCH` | `/v1/topics/{topic}/index/fields/{name}` | Change `source`/`expression` (never `type`) |
| `DELETE` | `/v1/topics/{topic}/index/fields/{name}` | Remove one field |
| `GET` | `/v1/topics/{topic}/index/stamps` | Stamp history, newest first |

A field is `{name, source: value|header|key, expression, type: string|long|double|boolean|timestamp}`. Names match
`[a-z][a-zA-Z0-9_]{0,62}` and must be unique per topic compared case-insensitively (`sportId` and `sportid` collide:
the stored metadata is a JSON object whose keys DuckDB compares case-insensitively); value paths use the timeline subset
`$.a.b[0]` (at most 6 steps). A name keeps its first declared type forever on a topic (409), and every topic feeding one
entity type must declare a shared name with the same type (409). Caps: `joxette.index.max-fields-per-topic` (16, at most
32) and `joxette.index.max-members` (32: entity types + fields).

Every write builds the candidate index plan the way the router will, so the API never stores a list the router would
refuse: a field-list problem is a `400` whose `errors` extension names the field (`[{field, message}]`); a topic that
feeds an entity type the index can't name (allowed by the entity API) is a `409` while fields are declared. After
storing, the write reloads the router and checks that the topic's plan carries the stored fields. If it doesn't (its
config stamp couldn't be registered: a collision or a failed insert), the write answers `503 ERR_UPSTREAM_UNAVAILABLE`;
the stored list stays, the topic records without metadata, and the next reload retries the registration.

Type checks compare names case-insensitively, like the collision rule: `sportid` can't take a different type from a
`sportId` declared earlier on the topic or on a sibling topic. Siblings are the other topics mapped to the same entity
type whose mode writes entity rows (`entity_only`/`both`).

Known gaps. Validation is serialized per node only: two nodes that declare the same name with different types at the
same moment can both succeed. The worst case is that field's stats in entity files merged across both types are poisoned
(spec 6.2) until it's renamed; nothing else is affected. The type-consistency check also runs only on field writes:
changing a topic's mode or its entity-source mappings doesn't re-check the fields it now shares with sibling topics.

### Preview

`POST /v1/topics/{topic}/index/preview` evaluates a candidate index config without writing anything (no config row, no
matcher, no stamp registration, no catalog row; it takes no write lock). Body: `{fields?, entities?: {<type>:
[{id?, messageType?, idSource, idExpression}]}}` plus either `messages: [{key, value, headers: [{key, value}]}]` or a
window `from`, `to`, `sample` (sending both is a `400`). Omitted `fields`/`entities` default to the stored config, i.e.
what ingest routes (the topic's entity sources when its mode writes entity rows, and its indexed fields), even when this
node's index plan for the topic failed; an entity type mapped to `[]` is removed from the candidate. A matcher may carry
the `id` of one of the (type, topic) pair's existing matchers: it keeps that identity in `matched` and in the
candidate's stamp; a matcher without one records no `matched` id; an unknown or repeated id is a `400`.

Response:

- per message `{partition, offset, timestamp, entities, matched, fields, skipped, conflicts: [{type, winnerOrdinal,
  winnerId, ordinal, id}], indexFailed}` (`indexFailed`: building the metadata threw; ingest would record the message
  without metadata; preview logs nothing for it);
- `matcherHits: [{type, ordinal, hits}]` (wins per matcher), `fieldSkips` (per field), `stamp` (what the candidate would
  get);
- `indexEnabled` (`joxette.index.enabled`), `currentPlanUsable` (false when this node's router has no usable plan for
  the topic: its plan failed to build or its stamp to register, so ingest records it without metadata), `conflictCheck`
  (ingest's `joxette.index.conflict-check`; preview always checks every later matcher on every message, as `all` with no
  sampling cadence);
- `warnings: [{field, reason}]`, non-fatal (still `200`): what `PUT …/index/fields` would refuse with `409` (a field's
  type changing on the topic, now or in its stamp history, or differing from a sibling topic's; `field` is
  `fields.<name>`; same validation context as the write, so siblings are those of the entity types the topic feeds now),
  and entity rules on a topic whose mode writes no entity rows (`field` `entities`);
- `truncated`, `truncatedReason` (`time` | `bytes`): see the limits.

Syntax and caps are validated like the field API (`400` with `errors`) and by `ConfigRepository`'s matcher checks.

Limits: at most 100 supplied messages, values up to 1 MiB each; `sample` 1..2000 (default 200), newest first; the
sample stops once the values read reach 64 MiB (`truncated`, reason `bytes`: the newest messages up to that point);
evaluation stops after 10 s of wall-clock time, checked before each message (`truncated`, reason `time`: the messages
evaluated so far). The sampling query has its own 10 s timeout (`503`).

Supplied messages get partition 0, offsets 0..n-1 and the current time. Sampled messages come from the general cassette
(`entity_only` topics: supply messages instead; a topic with nothing recorded yet samples nothing) and are read on the
stream timeline's pool (per-query `duplicate()`s of `streamsDuckDbConnection`), never on the shared connection.
Header matchers and header fields on sampled messages see the stored header text, not the bytes ingest saw. A value that
wasn't UTF-8 is stored base64, and ingest decodes it the same way (UTF-8 if valid, else base64; see "Header entity ids
use the stored header text" below), so preview and ingest agree on binary values. A null value is stored as `""`: ingest
fails that header matcher (counted as an extraction failure), the preview sees `""`, which is no id either (blank header
text is no id, below), so both fall through to the next matcher. Keys are the stored text too (UTF-8, or base64).
`POST …/matchers/preview` stays for single-expression checks.

### Deprecated (removed in the release after A)

| Path | Behaviour now | Replacement |
|---|---|---|
| `POST …/matchers` with a `messageType` exactly one matcher already has | updates that matcher in place (`position` ignored); 409 if several have it | `PATCH …/matchers/{id}` |
| `DELETE …/matchers/{messageType}` (a segment that is no matcher id of the pair) | deletes the single matcher with that label; 409 if several, 404 if none. A numeric segment is an id when a matcher has it (the id wins); otherwise it is read as a label. | `DELETE …/matchers/{id}` |

Both answer with `Deprecation: true` and a `Link: </v1/entities/{type}/sources/{topic}/matchers/{id}>;
rel="successor-version"` header, and log a `Deprecated: …` WARN at most once per hour per route and (type, topic).
A `POST` whose `messageType` no matcher has inserts as the new API does, with no deprecation header.

### Downgrade

An older binary ignores the `ordinal` column but fails on duplicate `message_type`s per (type, topic): before
downgrading past release A, make labels unique (or delete the duplicates).

## Release B: writing the index

Set `joxette.index.enabled=true`. Every general and entity row of a topic with entity rules or indexed fields gets
`metadata = {entities, matched, fields, stamp, skipped?}` built with `from_json(?, '<schema>')::VARIANT`; topics with
neither keep NULL. Tables created as `JSON` (a failed probe) keep NULL. Readers ignore the column until release C.

**Release note: B1 (the recorder attaches metadata) and B2 (the writers bind it) ship together.** Do not enable
`joxette.index.enabled` on a build that has B1 without B2.

Verify on a real catalog: rows in `ducklake_file_variant_stats` for `"entities"."<type>"`, `"matched"."<type>"` and every
field, `joxette.index.rows{outcome}`, `joxette.index.field.issues{field,reason}`, `joxette.index.build`, and the
performance guard (`-Djoxette.perf=true -Dtest=MetadataIndexWriteCostTest`).

### Write cost on the real path

Measured on the drain thread, 100k rows: 0 index members about 6.6 s, 3 members about 5.3 s, 10 members about 5.4 s.
No measurable write overhead at 100k rows (single run on the drain thread).

The recording bus carries a row's metadata only when that row was stored with non-NULL metadata, so the live stream never
claims an index the stored row lacks; `CassetteRecordingBus.publish(batch)` without counts carries none.

### Erasure and entity retention clear the index on the topic rows

A general row's `metadata.entities` names the entity ids its message was routed to, and the timeline answers indexed rows
from it (spec 8.3). So removing entity rows also clears the metadata of the general rows they came from (`metadata =
NULL`); those rows fall back to decoding, whose probes no longer find the removed ids. Index and decode then agree, and an
erased id is not findable through the index. The data stays; the row loses its index for every type and field (a later
read decodes it).

**Only topics with a written stamp are scrubbed.** Router reloads register a stamp for every topic with entity rules or
indexed fields, whatever `joxette.index.enabled` says (release-A catalogs already hold them). A reload with the index
enabled also sets the stamp's `written_from` (once, before any batch carries it; release-A rows migrate with NULL).
A topic with no stamp whose `written_from` is set has no general row carrying metadata: marks and stamps are never
removed, and readers ignore unregistered stamps. Every path below skips such topics: their general tables are neither
locked nor scanned. With the index never enabled (the default), these paths only delete entity rows, and a GDPR
delete never uses the drain. `joxette.index.enabled` is read at startup: enabling it takes a restart, whose first
reload marks the stamps. The stamps are read in the scrubbing transaction after its
first lake read, so a batch the snapshot sees has its stamp visible too.

- **GDPR delete** (`DELETE /v1/cassettes/entities/{type}/{id}`): no entity-table statement is pruned to the id's
  bucket, so rows written under an earlier bucket count are erased too (a legal obligation; it reads every file of the
  entity table). First, on the scrub service's own `duplicate()`
  with its commit-conflict retry: if no topic of the id's rows has a written stamp and a general table, the entity rows are
  deleted there; the drain isn't used and no general table is locked. Otherwise (or when that transaction kept losing
  commit races) the lake work runs on the write channel's drain
  thread, between two recorder batches and on the drain's own connection, so no append of this process can commit
  meanwhile (neither side loses a commit race) and the shared connection is not held. In one DuckLake transaction,
  every general row at a `(topic, partition, offset)` of the entity's rows is scrubbed (all copies of a redelivered
  message, bounded by the entity rows' `kafka_timestamp` range, only rows with metadata), then the entity rows are
  deleted. Either both happen or neither: a failed scrub fails the request with nothing changed. `known_entities`
  (main database) is deleted right after the commit on the shared connection, because one DuckDB transaction can write
  only one attached database; if that fails, retry the request. Topics without a general table (`entity_only`) are
  skipped. Compaction's lock is taken for the entity type and every general table scrubbed (409 while a merge or a
  retention run holds one); a general table outside the locked set is never rewritten (409, retry).
  Each queued piece of work is awaited for 30 s: one that hasn't started by then is withdrawn (503, nothing changed);
  one that is running completes on its own and keeps its compaction locks until then (503; repeat the request, which is
  idempotent, to confirm and delete `known_entities`). Recorders wait while a drain erasure runs (tens of ms per
  erasure); a lock release after a "still running" 503 runs on its own virtual thread, never on the drain.
- **Other entity tables keep the erased id** (known item): a message routed to several types has entity rows in each
  type's table, and their `metadata.entities.<erased type>` still names the erased id (the C4 entity-row scrubs were
  reverted). No read uses it today (entity-source cross-type filters are deferred); whoever builds those filters must
  scrub these rows on erasure or ignore the erased type's ids.
- **Entity retention shorter than a topic's**: an entity type's retention run scrubs the general rows at the positions
  of the entity rows it deletes (entity `recorded_at` older than the cutoff), in the same transaction as the delete, on
  retention's own connection. It scrubs every topic of those rows whose general table exists, except one whose topic
  retention ran in this run with retention no longer than the entity type's (it already deleted those general rows):
  longer or no topic retention, an unconfigured topic, an `entity_only` topic with a leftover general table and a topic
  whose retention was skipped this run (lock held, error) are all scrubbed. One "now" per run feeds every cutoff. When
  its transaction loses 5 commit races in a row (a topic appended to back to back), it runs once more on the write
  channel's drain thread, between batches, and completes there (INFO log with the stall); not started within 60 s or
  the queue full → skipped this run, nothing changed. If
  compaction holds a general table that needs scrubbing, the entity type is skipped this run (logged) rather than
  deleted unscrubbed. A repeat run issues no UPDATE: the entity rows are gone and scrubbed rows have no metadata.
- **Entity truncate** (`POST /cassettes/entities/{type}/truncate`):
  - The transaction that deletes the entity rows also clears the general rows still naming the type, at those
    rows' `(topic, partition, offset)`. Every copy of a message is cleared. Each topic's update is bounded by that
    topic's entity rows' `kafka_timestamp` range.
  - The topics and positions come from that transaction's own snapshot. A batch committed before it is deleted and
    scrubbed together; one committed during it makes the commit conflict, which is retried.
  - The general tables of the type's entity-row topics and mapped topics are locked up front. A table the
    transaction finds beyond those (a topic newly routed to the type) is locked before it is rewritten, or the
    truncate answers 409 with nothing changed.
- **Entity-type delete** (`DELETE /entities/{type}`) runs in this order:
  1. The config is deleted and the change published.
  2. This node's router is reloaded, so its recorders stop naming the type.
  3. Every general row naming the type is scrubbed (no time bound, topics of its entity rows and of its mappings).
  4. The table is dropped while the scrub's locks are still held.
  - It returns 404 only when neither the config nor the table exists, so a delete that failed with 409 can be
    repeated. A repeat whose config is already gone scrubs every general table with VARIANT metadata, each one
    locked: its mappings are gone, and its entity table may be empty while quarantined or in-flight writes still name
    the type.
  - Remaining window: batches routed before the reload but still in the write channel, and catalog-mode peers that
    reload on their own schedule, can write general rows naming the type after the scrub. Those rows name an id no
    entity table has, like a quarantined partial write. Repeating the delete clears them while the table exists.
- Both of these run on their own `duplicate()` of the shared connection (`http_timeout` 30 s), not the drain,
  because they can be large. They take compaction's lock for the entity type and each general table they rewrite
  (409 when busy) and retry commit conflicts, then answer 409 with nothing changed (`EntityIndexScrubService`).
- **Only these four paths scrub, and only general rows:** GDPR delete, entity retention, entity truncate,
  entity-type delete (a fifth path, the re-route job, removes entity rows too and keeps the invariant itself; see
  "Rebuild (re-route jobs)"). Deleting general rows (topic retention, topic truncate) leaves the entity rows' metadata as it
  is. Entity lanes don't read the index (deferred; see below), so this is harmless.
- **Deferred: entity lanes / `unattributed` from the general tables** (spec 8.3, C4). They need general and entity
  rows to always carry the same stamp, which isn't guaranteed. The code is kept switched off; the production
  `StreamSql` ignores `IndexRead.lanesFromGeneral`. Future design: a per-topic "general retained since" watermark.
- **Concurrent writes**: DuckLake fails a commit that deletes from (or updates) a table another transaction appended to
  meanwhile, and an append that races such a commit ("Transaction conflict"). Retention's scrub + delete (and a GDPR
  erasure racing another process or retention) retry their transaction 5 times with backoff (GDPR 100 ms, retention
  200 ms, doubling); a GDPR delete that still conflicts returns 409 with nothing changed, a retention run skips the type
  until the next run. A recorder that loses such a race retries its batch at once without degrading the sink (see
  `docs/write-resilience.md`, `joxette.write.commit_conflicts`).
- **Cost** (`-Djoxette.perf=true -Dtest='RetentionScrubTest#cost*,CassetteLifecycleServiceScrubTest#cost*'`, local
  disk, 1M general rows over 60 days with 200-byte values): retention scrubbing 500k rows took the run from about 220 ms
  to 255 ms and rewrote those rows' data once (about 9.4 MB of 19 MB; an UPDATE writes whole rows, payload included, and
  keeps the day partitions); the repeat run took about 20 ms with no UPDATE. Erasing one order (20 rows over 60 days) took
  60-180 ms.
- **Not covered**: an indexed general row whose entity row was never stored (a quarantined partial write) keeps naming
  the id, because the scrub finds rows through the entity table.

## Release C: reading the index

Timeline reads use the index while `joxette.index.enabled` (default false) and `joxette.index.read-enabled` (default
**true** since the flat `ix_stamp` read path, see "Read cost" below) are both on, read per request. Since writes are off
by default, reads change nothing until `joxette.index.enabled` is turned on. While either switch is off, the timeline
never loads the stamp registry and every statement is today's; turning writes off therefore also stops reads from using
rows indexed earlier (same answers, decoded).

The SOL preview and replay (`StreamSequenceLoader`) are readers too: `ix_<name>` dims (`docs/sol-specification.md`, "Index
fields") read the same arms as the timeline (arm I from the members for rows with a compatible stamp, arm F computes
them from the record with `FieldExtractor`), on their own pool (`solQueryExecutor`, per-query `duplicate()`s of
`streamsDuckDbConnection`, 30 s with the queue wait, 2 slots). Resolving the current stamps may refresh the registry on
the calling thread through the timeline's pool (10 s, outside the SOL deadline and retry). With either switch off every SOL
row takes arm F.

With both on, density and values read indexed members instead of decoding the value, header or key, for rows whose
stamp is compatible (spec 7.4, 8.2); every other row decodes as before, so answers don't change. Per query kind
(`docs/benchmarks/2026-12-11-index-read-cost.md`): entity hide/only filters stay bucket-pruned entity-table probes
(reading `metadata.entities` was 2–22× slower on density), and events never use the arms (every `kafka_value` chunk is
read for the page anyway) but still take attribution (`ix_stamp`, `metadata.entities`) and matcher columns from the
row.

An events page with an `only` filter takes no attribution columns: such a page is selective, so there is little router
work to save. It runs the reads-off statement and attributes through the router.

Nothing is read from a table whose `metadata` column isn't VARIANT, nor from a topics source any of whose
general tables lacks `ix_stamp` (a table the startup migration couldn't alter: the request decodes). Dim chips always
decode. Topic-source events take their entity from the
row's metadata when its stamp routes exactly the entity types this node's router routes for the topic today,
otherwise from the router as before. The registry
is refreshed every 30 s and after each router reload on this node.

### `indexed` hints on `/timeline/fields` and `/timeline/header-keys`

With reads on, each detected path or header key may carry `indexed: {name, type?, substitutes}`: the indexed field that
stores it on every source topic, where the stamp each topic writes today (the live router's, not merely the newest
registered one) is registered and contains that field. `type` is absent for header keys. The hint appears for any
declared field type, but reads only stand a field in for the path when `substitutes` is true (string, long or boolean
values; string headers and keys): a UI should promise faster reads only then. Even then substitution applies only to
density and values, and only on general tables that have `ix_stamp`; events and `find` never substitute, whatever the
hint says. A multi-topic source gets a hint only when
every topic indexes the path with the same field. `entity_only` topic sources may get an advisory hint (their general
table isn't written). With reads off, or when no field qualifies, `indexed` is absent and the response is unchanged. The
hints are computed once per request from one registry snapshot.

### What reads guarantee

- **Same answers.** Rows without a compatible stamp (recorded before the index, by an older node, under an older field
  definition, with a skipped field, or scrubbed by an erasure) are read exactly as before, row by row, so density,
  values and events equal the all-decode read. `MetadataIndexReadExactnessTest` checks this on a real DuckLake (Parquet
  and inlined rows) for a corpus written through the recorder's path in four phases: index off, index on, an indexed
  field redefined with a second entity type routed, then a GDPR erase and an entity truncate.
- **Arms.** On a general table the arms split on the flat `ix_stamp` column (`IndexArmPredicates.IX_STAMP`): arm I
  `ix_stamp IN (S)`, arm F `ix_stamp NOT IN (S) OR ix_stamp IS NULL`. The writer sets `ix_stamp` only for a row with
  metadata and nothing skipped, and every scrub that clears `metadata` clears it too, so arm I is the metadata test
  below for those rows; rows recorded before the column have `ix_stamp` NULL and are decoded (arm F). Entity tables
  have no `ix_stamp` and keep `stamp IN S AND skipped IS NULL` on `metadata`.
- **Deferred:** `entity:<type>` lanes and colour, and `unattributed`, still read the entity tables (see above).
- **Accepted divergences** (spec 8.3): copies of one message (same topic, partition, offset) routed to different ids
  match only their own id in arm I; a partial write (general row committed, entity row quarantined) keeps an indexed id
  no entity table has.
- **Read cost: why reads are on by default.** Routed per query as above, on the flat `ix_stamp` column, no measured
  query gets more than 10 % slower after the `only` fix (only-filtered events run the reads-off statement), and filtered density and values get about 5× faster
  (`docs/benchmarks/2026-12-11-index-read-cost.md`, "Routing check"; P0, H6, R and S1 datasets, fresh and compacted,
  0 mismatches against the all-decode read). Warm time against reads off (cold time, cold bytes):
  - Density: unfiltered ×0.95 (×0.89, 100 %); filtered ×0.21 (×0.10, 1.5 %).
  - Values: unfiltered ×0.20 (×0.08, 1.1 %); filtered ×0.20 (×0.07, 1.1 %).
  - Events, with each row's attribution timed as production does it: first page unfiltered ×1.02 (×0.94), next page
    ×1.01; `hide` filters ×0.99–1.03. `only` filters measured ×1.15–1.27 warm (cold about parity) when they still
    projected the attribution columns; they now run the reads-off statement, so they are at parity by construction.
  - Entity-filtered density: at parity with reads off (×0.91–1.10), where the previous VARIANT-index arms were 9–17×
    slower.
  - Not measured: the D7 (7-day) window, network latency or bandwidth limits (P1/P2), the previous VARIANT-index
    routing on anything but entity-filtered density, and data recorded before the upgrade: every such row has
    `ix_stamp` NULL and goes through arm F, so while a window holds mostly pre-upgrade rows density and values run as a
    two-scan `UNION ALL` (arm I finding little) instead of today's single decode scan. Earlier D7 runs (same document,
    top) point the same way. Set `read-enabled=false` if a deployment sees otherwise (for instance until pre-upgrade
    data has aged out of the windows it reads): answers are the same either way.
- **History: the VARIANT-only arms** (before `ix_stamp`; entity tables still split this way) were exact but not a
  read-cost win (spec section 14, q10):
  - Arm I skips row groups for an `only` filter on an indexed `string` or `long` field or an entity (in the test, arm I
    alone reads 1 of 20 row groups; a `long` filter carries `TRY_CAST(m AS BIGINT) = ?` per canonical value next to the text
    test so BIGINT stats can prune; `boolean` compares text only).
  - Metadata arm F (`NOT COALESCE(stamp IN S AND skipped IS NULL, FALSE)`, entity tables; general tables before
    `ix_stamp`) can't be pruned: no VARIANT predicate prunes NULL or
    not-indexed rows, and DuckLake doesn't use `ducklake_file_variant_stats` to skip files, so every row group's
    metadata in the window is read, pre-feature files included.
  - With Parquet prefetching on, any nested column (`metadata`, also `headers`) costs about 1 MB per column chunk per
    row group, whatever its size.
  - Net: today's arms read 107–287 % of the all-decode bytes locally (the test: `only` 61–63 % of the `hide` control,
    about 3× all-decode; density with an entity filter 6 %) and 100 % on S3 with small files.
  - Plan task C10 followed up with the flat `ix_stamp` column and the per-query routing above (S3 still wants
    `external_file_cache_remote_max_block_size=262144`).
- **`ix_stamp`: write side.** The general DDL has `ix_stamp VARCHAR` right after `metadata`; entity tables have none.
  The writer sets it to the stored metadata's stamp when the row has metadata and nothing skipped, else NULL. Startup
  adds the column to existing general tables. A table it couldn't alter heals at write time: the writer adds the column
  (or, if that fails too, writes the batch without it, so its rows are decoded through arm F and the resolver reads
  nothing from the index for a source including that table until the column exists); a binder error re-checks once,
  and `ix_stamp` never fails or quarantines a batch. GDPR delete, entity truncate, entity-type delete and entity
  retention clear `ix_stamp` together with `metadata` on the general rows they scrub.
- **Backfill: re-route jobs.** Rows written before `ix_stamp` existed keep it NULL and are decoded through arm F, even
  if their `metadata` is indexed, until a re-route job rewrites them (see "Rebuild (re-route jobs)" below); otherwise they
  fall out of the window or retention in time.
- **Rolling upgrade: scrubs by older nodes.** A node that predates `ix_stamp` scrubs with `SET metadata = NULL` only:
  a GDPR delete, entity truncate or entity-type delete it serves while newer nodes already write `ix_stamp` (also
  after a rollback and a second upgrade) leaves rows with `ix_stamp` set and `metadata` NULL, which arm I would read as
  NULL members. Finish the upgrade before serving GDPR deletes, truncates or type deletes, or keep
  `joxette.index.read-enabled=false` until every node runs this version. Leftovers heal at the next start:
  `IxStampRepair` runs `UPDATE … SET ix_stamp = NULL WHERE ix_stamp IS NOT NULL AND metadata IS NULL` on every general
  table with the column whose topic has a written stamp (`IndexedTopics`), in the background after startup on its own
  `duplicate()` (never blocking startup or recording), under compaction's lock per table (a table a merge holds is
  skipped). It logs a WARN with the row count when it cleared rows, DEBUG otherwise; a failure is a WARN and the repair
  runs again at the next start. Arm I is not guarded with `metadata IS NOT NULL`: that would cost the read path a VARIANT
  column test for a state only an older node produces. Test: `MetadataIndexReadExactnessTest`
  (`afterAnOldNodesScrub_theStartupRepairRestoresExactness`), `IxStampRepairTest`.
- **Snapshot restore.** A general table that lacks `ix_stamp` gets it added before a backup is reloaded into it, so a
  backup that has the column restores (its stamps kept); a backup without it restores with `ix_stamp` NULL.
- **Switches.** `read-enabled` (default true) turns reads on, exact either way; `false` turns them off and leaves writes
  running; `enabled=false` stops writing (stored metadata is harmless) and also stops reads.

### Which matcher matched

Every indexed row also records, per entity type, the id of the matcher whose id won (`metadata.matched.<type>`, a
`BIGINT`), and the stamp pins each matcher's id. Matcher labels are optional names for the message shape a matcher
handles; the API field is still `messageType` and entity rows still get the label in `message_type`. The stream
timeline's `matcher:<type>` dimension groups and filters by it, and `GET /v1/timeline/matchers` names the ids (see
`docs/stream-timeline.md#matcher-dimension`).

- **Only with reads on.** The dimension needs `joxette.index.enabled` (default false) and `joxette.index.read-enabled` (default true);
  otherwise every event reads `(none)` and `/timeline/matchers` is empty. There is no decode fallback: which matcher won
  for an unindexed row is recorded nowhere.
- **Which rows answer.** A row answers when its stamp routes the type (S_T, spec 7.4), whatever its matchers were then:
  the id was written by the same evaluation that wrote the entity id. This is a stamp-level test, unlike event
  attribution, which trusts only stamps routing exactly today's types.
- **Names.** Labels aren't hashed into the stamp, so names come from today's `entity_source_matchers` (refreshed with
  the stamp registry); a deleted matcher shows as `#<position>`, its position in the stamp the recorder writes today or,
  if it isn't there, the most recently registered stamp listing it.


## Fixes after release C

### Kafka keys are stored byte-exact

The writers used to bind `kafka_key` with `setString` into the BLOB column, a VARCHAR → BLOB cast that decodes `\xHH`
escapes. A key holding `\xHH` was stored mangled (`a\x41b` as `aAb`), and any other backslash (`a\b`, a trailing `\`)
or any non-ASCII character (`é`, emoji) failed the whole write batch, every other record in it included. The writers
now bind the key's UTF-8 bytes (NULL stays NULL), so every key is stored and `decode(kafka_key)` returns it exactly.
"Exactly" means the key as Joxette received it: the consumer deserializes keys with Kafka's `StringDeserializer`, so a
binary (non-UTF-8) key already became replacement characters at consume time, before and after this fix.

- **Reads (compatibility note: replay output changes after the upgrade).** Replay read the BLOB with `getString`,
  i.e. DuckDB's escaped BLOB text, which escapes `"` (`\x22`), `'` (`\x27`), control characters (tab `\x09`), the
  backslash (`\x5C`) and every non-ASCII byte. So every JSON key replayed as `{\x22id\x22:1}`, in the REST replay
  responses (`/cassettes/topics/…`, `/cassettes/entities/…`, SSE/NDJSON), exports and replay-to-topic. Replay-to-topic
  therefore **sent the escaped text as the key**, and with the `DEFAULT` partition strategy the escaped key could hash to
  a different partition than the original. Replay now returns, and replay-to-topic sends, the original key text
  (`COALESCE(TRY(decode(kafka_key)), CAST(kafka_key AS VARCHAR))`, `KafkaKeyText`), for rows recorded before the upgrade
  too: every topic whose keys hold such characters (any JSON-keyed topic) replays differently, now correctly. The
  timeline's `KEY_TEXT` is unchanged.
- **Filter pushdown on `$.key`.** `EQ`/`NEQ`/`GT`/`GTE`/`LT`/`LTE` compare the raw `kafka_key` with `encode('<value>')`
  (a BLOB constant, so the column's min/max stats still prune row groups; bytewise order is UTF-8 code-point order);
  `CONTAINS`/`MATCHES` read the key text; `IS_NULL`/`IS_NOT_NULL` the raw column. A non-ASCII value used to fail the
  query. These match comparing the replayed key text, except for old rows whose stored bytes are not UTF-8 (below).
- **Index.** Key-source indexed fields are no longer skipped (`coerced`) for a key with a backslash: they are written
  and read through the index. A key with an unpaired surrogate (never produced by Kafka's string deserializer) has no
  UTF-8 form and is still skipped.
- **Old rows.** No stamp or algorithm change is needed. Keys without a backslash that were stored (ASCII; any non-ASCII
  key failed its batch) have the same bytes before and after the fix. Keys stored mangled through a `\xHH` escape keep
  their mangled bytes, and their metadata lists the key field in `skipped`, so reads fall back to decoding them, as
  before. Such a row whose stored bytes are UTF-8 (`a\x5Cb` stored as `a\b`) now replays as the decoded text. One whose
  stored bytes are not UTF-8 (`\xFF` stored as the byte 0xFF) replays as DuckDB's escaped text (`\xFF`, which is the
  original key), while the timeline (`KEY_TEXT`) shows it as base64 (`/w==`); a pushed-down key comparison sees its raw
  byte, not that text.

### Header entity ids use the stored header text (behaviour change)

A `header` entity matcher used to decode the header with `new String(bytes, UTF_8)`, while header fields, the stored
header text (timeline, replay) and the preview use `decodeHeaderValue`: UTF-8 if valid, else base64. Matchers now use
`decodeHeaderValue` too, so a header-sourced entity id is exactly the header text the timeline shows.

- **Changed:** a matched header value that is **not valid UTF-8** used to give an id with replacement characters
  (`U+FFFD`, e.g. bytes `C3 28` → `"\uFFFD("`), and now gives its base64 text (`"wyg="`). Messages with such headers
  recorded after the upgrade land under the new id (and its bucket); entity rows recorded before keep the old id. To
  follow one entity across the upgrade, query both ids.
- **Unchanged:** valid UTF-8 values (ASCII, multibyte), and a null value, which is still a failed extraction
  (`joxette.recording.entity_extraction_failures`) so the next matcher runs.
- **Changed later (re-route jobs):** an empty or blank header value is no id (as for keys; not a failure), so the next
  matcher runs, and a header-sourced `literal` tagging rule doesn't label it. It used to give the id `""`. A null value is
  stored as `""`, so a message rebuilt from stored rows (preview, re-route jobs) now routes and labels exactly as ingest
  did.
- Rows recorded before this change with the id `""` keep it until a re-route job rebuilds them (the job routes their
  messages like ingest, so they then get the next matcher's id or none). The stamp algorithm (`ALGO`) is unchanged.
- Base64 ids may contain `/` and `+`. `GET /cassettes/entities/{type}/{id}` with an encoded `/` (`%2F`) in the id may be
  rejected by Tomcat; value-field ids could already contain `/`. Use the entity listing/search or the timeline for such
  ids.
- No stamp or algorithm change: header fields already used `decodeHeaderValue`, so no indexed field value changes, and
  an indexed row's `metadata.entities.<type>` was written by the same evaluation as its entity row (old rows: old id in
  both places, new rows: new id in both), which is all entity reads rely on (spec 7.4).

## Rebuild (re-route jobs)

`POST /v1/reroute-jobs` rebuilds a topic's recorded rows under the rules saved now (matcher-editor spec §11, as
changed by `docs/superpowers/specs/2026-12-12-rebuild-single-process-design.md`): entity rows' ids, buckets and
`message_type`, the general rows' `metadata`, `ix_stamp` and `message_type`, and `known_entities`. It runs in place, in
chunks, and readers see old and new rules mixed while it runs. It is the way to backfill the index and tagging for rows
recorded earlier.

- **Single process only.** Allowed with the embedded DuckDB catalog; Quack or PostgreSQL catalogs answer
  `409 multi-process-catalog`. The cluster version waits for shared coordination state (spec §19).
- **Scope.** A window (`from`/`to`, at most `joxette.reroute.max-window`, 31 days, with `scope` `index` and/or
  `messageTypes`) or `wholeTopic: true` (no window, no `scope`: every scope the topic supports; planned in segments of
  at most `max-window-messages` positions). Topics with a raw stream rebuild from the general table; `entity_only`
  topics from what was matched into their entity tables.
- **Pause.** Each chunk's apply is one maintenance task on the write channel's drain, so recording of all topics waits
  during it: at most `pause-max` (2 s) per chunk, at most once per `pause-min-gap` (10 s). The chunk sizer aims each
  apply at half the budget left after the fixed per-apply cost (the fastest writing apply so far), never above the
  proportional fit.
- **Estimate.** `GET /v1/reroute-jobs/estimate?topic=&from=&to=` (or `wholeTopic=true`) returns the window's message
  count and a duration at `joxette.reroute.estimate-messages-per-hour` (350000); the dialog shows it as a line.
- **Flushes.** Chunk inserts stay inlined, so the job flushes its own tables on the drain too (a flush there can't lose
  a commit conflict to a recorder): a table once the job wrote `joxette.reroute.flush-rows` (20000) rows to it since its
  last flush, and every table written at each segment's end, before the compaction request. Each flush is one more
  pause (meter `joxette.reroute.pause{phase=flush}`), spaced by `pause-min-gap` like an apply, under the job's locks
  (waiting at most `lock-wait`). A flush that can't take the locks, can't be queued or fails is skipped with a WARN:
  the job goes on and the rows stay inlined, and readable, until a later flush. A flush pause is not bounded by `pause-max`: it typically grows with the table's total inlined rows, the
  recorder's included. File fan-out: a flush of an entity table writes up to one Parquet file per (bucket, month)
  partition it touches, so 20000 rewritten rows can become a few hundred small files (the threshold compaction after
  each segment merges them). Keep `joxette.reroute.flush-rows` below `joxette.compaction.threshold.inlined-flush-rows`
  (50000), or the compaction monitor flushes the job's tables first. On object storage with ~20 ms latency an
  entity-table job flush pauses recording for 7–24 s whatever the setting (`docs/benchmarks/2026-12-12-rebuild.md`,
  "Latency profile P1"). Its lock wait does not show `WAITING_LOCK` and does not
  react to cancel. Every other flush path (threshold, cron, manual, topic compact, the `known_entities` rebuilds) takes
  the same table locks (`InlinedFlusher`) and skips a held table.
- **Metadata invariant (spec §11.6).** Per chunk, in the same transaction as the entity changes, a general row gets new
  metadata only when the topic's stamp has `written_from` set and every routed type's entity rows equal what the rules
  produce for it; otherwise `metadata` and `ix_stamp` are set NULL (the same effect as the erasure scrub). On a topic
  without a written stamp the job neither reads nor nulls metadata.
- **Erasures are not undone.** Entity ids and windows are checked against the deletion ledger, retention cutoffs and
  truncation watermarks; the job needs the erasure-ledger key. A window starting before the ledger's `installed_at`
  needs `confirmPreLedgerErasures: true`; that `400` carries a `completeFrom` extension (the ledger's `installed_at`).
- **`written_from` is a flag, not a time bound.** After a job, rows recorded before `written_from` carry the stamp.
  Nothing reads `written_from` as a time; the scrub gate only tests that it is set.
- **`known_entities`.** The job applies count deltas per chunk (set-based, batches of 500) and a whole-topic job ends
  with the known-entities rebuild for its routed types; it writes no deltas for the types that rebuild covers, so the
  registry lags until the rebuild. A whole-topic job that applied chunks and ends any way but `SUCCEEDED` before the
  rebuild (cancel, failure, interrupt, restart) is persisted `knownEntitiesStale`; a successful rebuild on resume clears
  it. The deltas run after the chunk's locks are released, so at their end the ids they
  inserted or updated are checked against the erasure ledger (one `synchronized(duckDB)` block) and the registry rows of
  ids erased meanwhile are deleted: an erased id is never registered again. Results are approximate
  (`knownEntitiesApproximate`), and `knownEntitiesStale` is set when the final rebuild failed (the job still ends
  `SUCCEEDED`) or when a chunk apply outlived its watchdog (`INTERRUPTED apply-unfinished`: if it commits later, its
  deltas are never written). Startup recovery also marks stale any interrupted or cancelled job with applied chunks or
  that was rebuilding.
- Re-routed rows are history: they are not published on the live recording bus.
- Job model, statuses and `error.reason` codes: CLAUDE.md "Rebuild / re-route jobs"; benchmark:
  `docs/benchmarks/2026-12-12-rebuild.md`.

### `rebuild-known-entities`

`POST /cassettes/entities/rebuild-known-entities` now sets `message_count`, `source_topics` and `last_message_type`
(before, it did not). The result is always approximate: ingest running during the rebuild can be missed or counted
twice. `last_message_type` is the newest row's; ties break on `recorded_at`, `topic`, `kafka_partition`, `kafka_offset`,
which across partitions is best-effort.

## Matcher editor (P1)

### Rule list versions and `If-Match`

Every rule list has a version: the first 16 hex characters of SHA-256 over its canonical JSON (an array in evaluation
order; keys in lexicographic order, every key present, `null` for absent; ordinals excluded). Entity matchers hash
`{id, idExpression, idSource, messageType}`, so a rename changes the version but not the stamp.

- `GET /v1/entities/{type}/sources/{topic}/matchers` → `{version, matchers}` and `ETag: "<version>"`;
  `GET /v1/entities/{type}/sources` adds `matchersVersion` per source.
- `PUT …/matchers` accepts `If-Match: "<version>"`: read, compare and replace run in one transaction on the config
  connection; a mismatch is `412 ERR_PRECONDITION_FAILED` with `currentVersion`; losing to a concurrent writer of the
  same config database (write-write conflict, or a constraint violation when both started from the same list) is `412`
  with `reason: "concurrent-write"` and no `currentVersion`: reload. Without `If-Match` the `PUT` is unconditional.
- `PUT` answers the list with the new version as `ETag`; `POST`/`PATCH` bodies add `listVersion`; `DELETE` answers `204`
  with the new version as `ETag`.
- The config database is per process in multi-node deployments, so the check is per node until the config tables are
  shared (spec 19).
- Indexed fields: `GET /v1/topics/{topic}/index` adds `fieldsVersion` and `storedFields` (the stored list the version
  covers; `fields` is this node's applied plan) in the body only. `PUT …/index/fields` takes `If-Match` (checked before
  the list is validated, and again in the replace's transaction) and answers the list with the new version as `ETag`;
  `POST`/`PATCH` add `listVersion`; `DELETE` carries `ETag`. A `503` with `reason: "stamp-not-registered"` means the
  list was stored and this node records the topic without metadata until its next reload; any other `503` may mean
  nothing was stored.

### Preview sampling

`POST /v1/topics/{topic}/index/preview` samples one row per `(topic, kafka_partition, kafka_offset)`, the newest
recorded copy, so redelivered copies count once:

- `spread: "newest"` (default), optionally without `from`/`to`: a top-N of the newest `sample × 1.1` rows by
  `kafka_timestamp`, topped up (up to 3 times) when copies leave it short, then the payloads of the kept copies. The
  sample stops before its values would pass 64 MiB (newest first, `truncatedReason: "bytes"`; a single larger value is
  taken alone).
- `spread: "even"` (needs `from`/`to`): counts the window's rows (`windowTotal`, copies included), reads the window's
  narrow columns in order and keeps every k-th row (k = ⌈rows / sample⌉); past 64 MiB k doubles until the values fit
  (the sample thins evenly, `truncatedReason: "bytes"`).
- Payloads are fetched in batches of kept rows (32 first, then sized from the average value read so far to what the
  cap still allows, at most 500), each bounded by its own rows' `kafka_timestamp` and `recorded_at` ranges
  (`BETWEEN`). All sampling queries share one 10 s deadline on the timeline pool. Per message the response adds `winners`
  (`{<type>: <position>}`: the 0-based position of the deciding matcher in the type's evaluated list, i.e. the
  request's order for a type it sends and the stored ordinal order for an omitted one; the same numbering as
  `matcherHits[].ordinal`) and, for sampled messages, `stored.messageType` (the general row's label).
- `entity_only` topics (no general table) are sampled from the entity tables of the types the topic is routed to now
  (its stored entity sources; rows left in a type it no longer feeds are not sampled; a type's table is
  `entity_<normalized type>`): distinct positions of rows with `topic = ?`, same spreads and caps. `windowTotal`
  counts rows, a copy per table included, but `even` steps over positions (k = ⌈positions / sample⌉), so a message
  stored in several types is not kept more often. Of a position's copies the newest recorded one is kept, ties going to
  the lowest type name, and its payload is fetched from that copy's table only (the join includes the table). The
  response says `sampledFrom: "entity"` and each message `storedIn: <type>` (the configured name of the table holding
  the kept copy); `stored.messageType` is null (entity rows carry no general label). Only messages that matched an
  entity when recorded are there; a topic feeding no type samples nothing. An entity table is sorted by `entity_id`,
  so once compacted its files span a month and the `kafka_timestamp` bounds prune nothing: every payload statement
  reads the values of the copy table's month(s) it touches (measured: ~500 MB for 1 GB/month per type, against ~40 MB
  on uncompacted files). Entity payload batches therefore grow to the whole sample (32 rows first, then sized by bytes
  up to 2000 rows), so a sample usually takes two payload statements; narrow windows still cost much more than on a
  general table.
- The response adds `sampledFrom` (`general`, `entity`; null for supplied messages) and `sampledAt`. `messages` and
  `from`/`to`/`sample`/`spread` are exclusive (`400`); `sample` outside 1..2000, an unknown `spread`, `even` without a
  window, a window without `from < to`, or a `from`/`to` outside years 1..9999 is a `400` with `errors`. Parse
  trees of the sample are kept only when `suggest` is sent.
- Every sampled answer carries `sampleId`. A request with `sampleId` (instead of `from`/`to`/`sample`/`spread`) skips
  sampling and evaluates the same messages, so counts compare across edits. Samples stay on the node for 5 min after last
  use, LRU within `joxette.index.preview.sample-cache-bytes` (default 256 MB of message bytes; budget about twice that
  in heap). The cache keeps the sampled messages, never their parse trees; a sample larger than the budget still
  answers its own request and is the first evicted by the next one. An unknown or evicted id is `410
  ERR_SAMPLE_EXPIRED` (`reason: "sample-expired"`): re-sample. A `sampleId` of another topic or sample source
  (`general` / `entity`, e.g. after the topic's mode changed), or sent with `messages` or with
  `from`/`to`/`sample`/`spread`, is a `400`.
- `joxette.index.preview.sample-cache-bytes` must be positive (startup fails otherwise; there is no "disabled" value).
  It counts value and header value bytes plus the UTF-8 length of keys and header keys. A `410` names the `sampleId`
  only when it has the form this node issues (a UUID); anything else is not echoed.
- `X-Joxette-Preview-Session: <uuid>` (a UUID, any case, else `400`): a newer preview with the same session cancels
  the evaluation of the older one still running on that node, which answers `409 ERR_CONFLICT` with `reason:
  "superseded"`. A newer request for the same topic and sample spec (source, spread, window, size) attaches to an
  in-flight sampling instead of starting another, so a burst of edits never restarts the query, and evaluates its
  result (waiting at most its own 10 s sampling deadline, then `503`); one with a different spec or topic, or one that
  doesn't sample (`messages` or `sampleId`), cancels it (requests waiting on it answer `409` `superseded`). A failed
  sampling fails every request attached to it. A request answered `400` or `410` (expired `sampleId`) supersedes
  nothing (both are checked first). A finished sampling is held only by the sample cache, never by the session.
  Sessions are per node, forgotten after 5 min idle, and at most 1024 are kept (least recently used out). Without the
  header nothing is shared or cancelled.

### Preview compare (stored vs draft)

`compare: true` compares the draft's id per message with what is stored in the entity tables (never `metadata`): one
query per candidate type, `SELECT kafka_partition, kafka_offset, entity_id FROM lake.main.entity_<type>` joined to the
sample's positions (a bound `VALUES` list), `topic = ?`, bounded by the sample's own `kafka_timestamp` span, on the
preview's timeline-pool connection. A type without a table has nothing stored.

- **Once per sample.** The result is kept with the `sampleId` and reused by every later preview of that sample, so
  edits never re-run it; its size (per position 64 bytes plus the ids) counts in `sample-cache-bytes`. A `timeout` is
  kept only when its lookup started with at least half the 10 s budget left; one that started on a nearly spent
  deadline (or never ran because the deadline had expired) is retried by the next request. A sampling request with `compare` runs it as part of the sampling (same
  deadline and cancel token), so requests attached to that sampling share it. A sample taken without `compare`, or a
  draft adding a type, looks the missing types up on the first request that needs them, before evaluating, under that
  request's 10 s deadline; requests arriving meanwhile wait for it (at most their own deadline, then `timeout`, not
  kept; a waiter that is superseded stops waiting and answers `409`), and a superseded request still finishes it. The
  types compared are the candidate's plus every type the request's `entities` names, so a type whose matchers the draft
  removes shows its stored ids as `lost`. Supplied `messages` are never compared (`compare` is `null`).
- **Never fails the preview.** A timeout or error becomes `compare.status` `timeout` / `unavailable` (the first non-ok
  type by name), and that type's totals and per-message ids are omitted.
- **Response.** Per message `stored.entities: {<type>: [ids]}` for the compared types (every stored copy's id, sorted:
  copies may carry different ids; `[]` when none is stored). Totals per type over the evaluated messages: `changed` (stored
  ids, draft id not among them), `gained` (none stored, a draft id), `lost` (stored ids, no draft id). A message whose
  entity row is missing (never matched, erased, expired, truncated, quarantined) counts as none stored.
- **Cost.** Entity tables are sorted by `entity_id` within `(bucket, month)` partitions, so the time bound prunes
  little after compaction and file count dominates: measured locally (one type, `feed` = a third of the rows, 256
  buckets): 2 M rows in 20,480 uncompacted files + 1,000 inlined: Latest 500 50–90 ms, 2,000 positions over a day
  250–470 ms, over 30 days 1.9–2.2 s; the same compacted to 512 files: 50 / 94 / 122 ms; 20 M rows compacted (512
  files, 415 MB): 117 / 255 / 380 ms. Types run one after another; on object storage expect file opens to dominate.

### Preview suggestions

`suggest: {type}` adds `suggestions[]`: fields of messages the draft gives no `<type>` id, grouped by stored
`message_type` ("(no type)" for none). Kept when present (non-blank) in ≥ 90 % of the group, every value a string or
integer of 1–128 characters, ≥ 2 distinct values in groups of ≥ 5, not all ISO-8601 timestamps, and not already in the
draft; ranked by agreement with the draft's ids on covered messages (`agreesWith` at ≥ 95 %), then a name hint (`id`,
`…Id`, `…_id`, or the type's name), then presence; at most 3 per group and 10 in total. Skipped with
`suggestionsTruncated: true` when less than 1 s of the 10 s evaluation budget is left. An invalid `suggest.type` is a
`400` (before the session's running request is superseded).

- **Inside the evaluation.** Candidates are extracted per message as it is evaluated (same cancel token: a superseded
  request answers `409`), so the time counts in the 10 s budget and no parse tree outlives its message. Per message at
  most 128 candidates: the key, the first header of each name (value decoded as stored, like a header matcher reads
  it; values over 512 bytes are never ids), then the value's leaves breadth-first (shallow leaves before deeper ones;
  depth ≤ 6, arrays by their first element). Each group tracks at most 1,024 candidates (first seen in it), all groups
  together 16,384; covered messages count agreement for candidates a group tracks plus 1,024 others, so dynamic keys
  (`{"markets":{"m123":…}}`) can't crowd out another group. When a cap drops a field of an uncovered message the
  response says `suggestionsCapped: true`. A value that is not a string or integer of ≤ 128 characters keeps no text;
  distinct values are counted as 64-bit hashes. Nothing is kept with the `sampleId`.
- **Already in the draft** is compared after normalising the draft's value expression: `['seg']` / `["seg"]` → `.seg`
  for keys matching `StreamLimits.SEGMENT`, whitespace removed.
- **Cost** (measured locally, 2,000 messages, parse + extraction): ~1 KB nested values 26 ms (parse alone 18 ms),
  ~64 KB nested values ~490 ms (parse dominates; extraction ≤ 20 ms), retained ~0.1 MiB; a worst case of 200 distinct
  100-character id-like leaves per message retains ~3 MiB (~130 ms); 2,000 groups of one message each with 200 new
  dynamic keys (the 16,384 backstop applies) ~5 MiB.

### Error fields name the list position

Validation errors of the preview and of `PUT …/index/fields` name the entry: `errors[0].field` is
`entities.<type>[<i>].idExpression` / `.idSource` / `.id` (a duplicate key-source matcher: `entities.<type>[<i>]`), or
`fields[<i>].name` / `.expression` (`i` = list index); the `message` text is unchanged. A missing or unknown `source`/`type`
of a field is rejected while parsing and keeps `source`/`type`. An error naming no index (`fields`,
`entities.<type>`) concerns the whole list.

### Deletion ledger (P1)

- A GDPR delete (`DELETE /v1/cassettes/entities/{type}/{id}`) first inserts `(entity_type, key_id,
  HMAC-SHA-256(key, type || 0x00 || id))` into `entity_erasures` (shared connection; a repeat erasure refreshes
  `erased_at` to the newer time, `GREATEST`, so it never moves back), then
  takes its compaction locks and deletes. The id itself is never stored. A ledger row can therefore exist while the
  entity's data remains, when the delete then failed (`409`/`503`); repeating the request completes it.
- An entity truncate writes `entity_truncations (entity_type, incarnation = entity_type_configs.created_at,
  truncated_at)` after its delete, while it still holds its compaction locks (a re-route chunk can't take them in
  between and miss the watermark); if that write fails it answers `503` with `reason: "truncation-not-recorded"` and is
  repeated (it deletes nothing more and writes the watermark). Entity-type delete writes no watermark: it ends the
  incarnation.
- `rebuild-known-entities` records its start and end in `known_entities_rebuilds`; every node writes its
  `node_capabilities` row (`['deletion-ledger', 'tagging-rules-v2']`) at startup and with each heartbeat; `entity_erasure_ledger_info`
  holds `installed_at`, which re-route jobs read as `complete_from` (the first start of the build that has the ledger):
  a job whose window starts earlier needs `confirmPreLedgerErasures`.
- Keys: `joxette.security.erasure-ledger-key` (`<keyId>:<base64 secret ≥ 32 bytes>`) and
  `joxette.security.erasure-ledger-previous-keys`. Without a key a fixed derived key is used (WARN at startup):
  erasures are never blocked. A configured key that is malformed fails startup (the message names the property and the
  key id, never the secret). If the ledger row of a GDPR delete can't be written, the delete answers `503` with
  `reason: "erasure-not-recorded"` and deletes nothing: repeat it. `/health` reports `erasureLedger.unknownKeyIds` for ledger rows no configured key
  provides. Secrets never appear in `/config/runtime`, logs or `/health`.
- **Snapshot restore:** `POST /cassettes/snapshots/{id}/restore` leaves the ledger tables (`entity_erasures`,
  `entity_truncations`, `known_entities_rebuilds`, `entity_erasure_ledger_info`, `node_capabilities`) as they are: they
  are stripped from a staged copy of the snapshot that `IMPORT DATABASE` reads (the snapshot's own files are never
  modified, so it keeps its ledger and can be restored again), so `installed_at` and every erasure recorded after the
  snapshot survive. The lake rows, however, come back as they were at the snapshot: **data erased after the snapshot is
  restored with it**, and those erasures must be repeated. The restore logs a WARN with their number ("at least N
  erasure(s) recorded after snapshot …", a count only). It is a lower bound: a GDPR delete whose ledger row predates the
  snapshot but whose delete committed while the snapshot was being exported is not counted. Staging copies (they hold
  config rows, broker credentials included) are deleted after each restore, and leftovers of a crash at startup and
  before the next restore. The ledger lists them (`entity_erasures.erased_at` later than the
  snapshot's `created_at`) by digest only, never by id: the ids have to come from the requests' own records.
  `reroute_jobs` is left alone the same way: jobs that ran after the snapshot stay in the history, and a job that was
  active in the snapshot never comes back active without a runner (which would block its topic with `409 active-job`).
- **Scope:** the ledger lives in the config database of the process that served the erasure. On a single-process
  deployment an erased id is never re-created by the re-route job (P3); in a cluster the guarantee is best-effort per
  node until the shared coordination state (spec 19).

**Release note (P1):** set `joxette.security.erasure-ledger-key` on every node (a malformed key now fails startup); the ledger is per process, so its
guarantee is complete on single-process deployments and best-effort per node in clusters until the shared coordination
state lands; finish the rolling upgrade promptly (erasures served by older nodes during it are not recorded); repeat
erasure requests made before or during it (idempotent: they now record the ledger entry).

## Matcher editor (P2)

### Tagging rules are ordered and may take their label from the message

`topic_message_type_matchers` is rebuilt with `id`, `ordinal` and `label_from` (`literal` | `value` | `firstKey`); the
existing order (`rowid`) becomes the ordinal and every existing rule stays literal. Rules run in order; the first that
yields a label wins: `literal` its label, `value` the extracted text when it is 1–128 characters of `[A-Za-z0-9._:/-]`
(a number or boolean counts by its text; an object, array or `null` yields none), `firstKey` the first key (document
order) of the value's top-level object when it passes the same check (source `value`, no expression; a duplicate key
anywhere, a non-object, `{}`, invalid JSON or a value that is not UTF-8 yields none). Otherwise the next rule runs.

API: `GET /v1/topics/{topic}/matchers` (the array as before, each rule with `id`, `ordinal`, `labelFrom`; the list
version as `ETag`), `PUT` (the ordered list, also the reorder; `If-Match` as for entity matchers; array body, new
version as `ETag`), `POST` with `position`, `PATCH …/{id}` (absent fields keep their value), `DELETE …/{id}`; `POST` and
`PATCH` bodies carry `listVersion`, `DELETE` answers `204` with `ETag`. The tagging version hashes `{id, idExpression,
idSource, labelFrom, messageType}`. `DELETE …/{label}` and the label upsert of `POST` stay one release, deprecated
(`Deprecation: true` and a `Link` to the rule's id). At most 32 rules; exact duplicates (same source, expression and
`labelFrom`, whatever the labels) are a `400` with `errors[0].field = "rules"` (other errors name the rule's field
without a list index). Every successful write reloads the router, as before.

**Release note (P2), behaviour changes:** the deprecated `POST /topics/{topic}/matchers` now rejects a rule that
duplicates another (same source, expression and `labelFrom`: `400`) and a literal label that several rules share
(`409`; address them by id); it also validates like every write, so a `value`/`header` rule without an expression,
accepted before, is a `400`. `PATCH …/{id}` can't clear `idExpression` by sending `null` (absent and `null` both keep
it; switch the source to `key` or replace the list with `PUT`). A numeric `DELETE …/{segment}` is read as an id first; only when
no rule of the topic has that id does it fall back to the label (so a label `404` or `0123` can still be deleted by
label, but not one equal to an existing id: delete by id). The same holds for entity matchers. A deprecated `POST` of an
existing literal label (trimmed) updates that rule in place and ignores `position`. The `POST` response now omits null
fields (`messageType` of a `value`/`firstKey` rule, `idExpression` of a key-sourced one). A conditional `PUT` that loses
to a concurrent writer is `412` with `reason: "concurrent-write"`.

**Release note (P2), upgrade:** finish the rolling upgrade before editing tagging rules: an older node's label upsert
fails once the table is rebuilt, and an older router reads `NULL` labels for `value`/`firstKey` rules. Use
`value`/`firstKey` rules only after every node runs P2. A downgrade past P2 requires deleting `value`/`firstKey` rules
and making literal labels unique per topic first. Each P2 node advertises `tagging-rules-v2` in `node_capabilities`; an
enforced cluster-wide gate waits for the shared coordination state (spec 19).

### Preview of tagging rules and field issues

`messageTypes: [{id?, messageType?, labelFrom, idSource, idExpression?}]` in the preview request is the draft tagging
list in evaluation order (omitted: the stored rules). Each draft is validated as `PUT …/matchers` validates its body
(`idSource` required, at most 32, no exact duplicates, ids the topic's own and each listed once); errors name
`messageTypes[<i>].<field>` (`messageTypes[<i>]` for a duplicate key-sourced or `firstKey` rule, `messageTypes` for the
size cap or a `null` entry). Labels come from the router's own code (`TaggingLabels`) over the message's single parse, so
preview and ingest agree. Per message the response adds `messageType` (the label, `null` when no rule labels it),
`messageTypeOrdinal` (the deciding rule's 0-based list position) and `fieldIssues` (`{<field>: coerced | invalid |
non_scalar | too_long | duplicate_key}` for every field in `skipped`; reason tags only, never values); totals add
`typeHits` (`[{ordinal, hits}]`, positions that decided at least one evaluated message). The draft is not part of the
sample: a `sampleId` is re-evaluated under any draft. Tagging runs inside the evaluation loop, so the time budget and a
superseding request stop it like the rest.

### Discriminator suggestions

`suggest: {kind: "messageType"}` (instead of `suggest: {type}`; both, or any other `kind`, is a `400` naming `suggest` /
`suggest.kind`) suggests tagging rules in `suggestions[]`, group `(all)`, each with `labelFrom` (`value` or
`firstKey`) and either `purity` or `entropy` (`agreesWith` null, `nameHint` false; id suggestions carry `labelFrom`,
`purity` and `entropy` as `null`). Candidates are the id suggestions' (the key, the first header of each name, value
leaves breadth-first, same caps) plus the first key of a top-level JSON object (a `firstKey` rule: source `value`,
expression `null`, read from the strict parse as the router does). One is kept when it is present in ≥ 90 % of all
evaluated messages with 2–50 distinct values, every one a label the router keeps (1–128 characters of
`[A-Za-z0-9._:/-]`; booleans, floats and longer values never qualify), and the draft (or stored) list has no `value`
rule on the same source and expression (normalised as above) or, for the `firstKey` candidate, no `firstKey` rule:

- **With at least two stored message types** in the sample: `purity` = the share of the messages carrying the candidate
  whose value maps, by majority, to their own stored type (per distinct value, the count of its most common stored type,
  summed, divided by the messages carrying the candidate). Messages without a stored type count as one more type,
  "(no type)", in the purity, but not toward the two. Kept at ≥ 0.95, ranked by purity, then presence, then fewest
  distinct values.
- **Otherwise** (a topic without tagging rules: everything is "(no type)"): `entropy` = Shannon entropy of the value
  distribution divided by log2 of its distinct count (1 = balanced), rounded to 9 decimals. Kept at ≥ 0.5, so one
  dominant value doesn't win; ranked by fewest distinct values, then entropy, then presence.

Ties go by source, expression (none first) and `labelFrom`, so the same sample gives the same list in any order. When
at least half the evaluated messages are single-key objects, a kept `firstKey` suggestion comes first. At most 5.
Collected per message inside the evaluation like id suggestions (same budget, `suggestionsTruncated` and cancel token);
at most 1,024 candidates are tracked (first seen) and each keeps at most 50 distinct labels with a count per stored
type, dropping them once it can't qualify; a dropped candidate sets `suggestionsCapped: true`. No extra reads.

### Editors

Three UI editors share one shell (draft in the tab's `sessionStorage`, preview on POST …/index/preview, Save with
`If-Match`): `/topics/{topic}/matchers/{type}` (entity matchers of one pair), `/topics/{topic}/tagging` (tagging rules;
accepting a discriminator suggestion adds a `value` or `firstKey` rule at once) and `/topics/{topic}/index-fields`
(indexed fields). The topic page shows read-only summaries with "Edit tagging rules" / "Edit indexed fields".

The fields editor saves with the plan's `fieldsVersion` and refuses to open without it. A stored field's type is locked
while it keeps its name (renaming is delete + add: readers see a new field, and renaming back restores the stored type).
A preview warning for `fields.<name>` (a type the write would refuse with `409`) blocks Save on that row. Its counter
shows fields and members (each entity type the topic feeds counts one) against `joxette.index.max-fields-per-topic` and
`max-members` from `/config/runtime`; without them the editor uses the default field cap and leaves the member cap to the
backend's `400`. With the index off it says nothing is written until it is enabled.

### Building a rule from a peeked message

The playground is retired (its URL redirects to the tagging editor); the broker topic page's "Build a rule from this message…" hands the peeked message to the tagging or entity matcher editor (`data=message`) in that browser history entry's state (session only, kept by in-place URL writes): message contents are never put in the URL, so a link opened elsewhere previews the latest messages instead. A base64 value is decoded when it is UTF-8; a binary one can only be tested by key and header rules. The old playground route is kept one release as that redirect; `POST /v1/matchers/preview` stays for single-expression checks, unused by the UI.
