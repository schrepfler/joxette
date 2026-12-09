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
Header matchers and header fields on sampled messages see the stored header text, not the bytes ingest saw: a value that
wasn't UTF-8 is stored base64 (ingest decodes the raw bytes), and a null value is stored as `""`, so their results can
differ from ingest for binary or null header values. Keys are the stored text too (UTF-8, or base64).
`POST …/matchers/preview` stays for single-expression checks.

### Deprecated (removed in the release after A)

| Path | Behaviour now | Replacement |
|---|---|---|
| `POST …/matchers` with a `messageType` exactly one matcher already has | updates that matcher in place (`position` ignored); 409 if several have it | `PATCH …/matchers/{id}` |
| `DELETE …/matchers/{messageType}` (non-numeric segment) | deletes the single matcher with that label; 409 if several, 404 if none. A label made only of digits is read as an id; delete it by id. | `DELETE …/matchers/{id}` |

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

- **GDPR delete** (`POST /cassettes/entities/{type}/{id}/delete`): the lake work runs on the write channel's drain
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
  idempotent, to confirm and delete `known_entities`). Recorders wait while an erasure runs (tens of ms per erasure).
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
- **The other entity tables**: a message routed to several types has one entity row per type, each carrying the
  message's metadata. Entity lanes of a type on a topics source read the general row in arm I and the entity rows
  whose own stamp is incompatible in arm F, so the two must stay alike: both the GDPR delete and entity retention also
  set `metadata = NULL` on every other entity table's rows at the removed rows' `(topic, partition, offset)` (all
  copies, bounded by the removed rows' `kafka_timestamp` range, only rows with metadata), in the same transaction
  (`EntityRowsScrub`). Those tables' compaction locks are taken first, only for types that hold such a row (GDPR: 409
  while a merge holds one; retention: the type is skipped this run); an entity table holding such a row without a lock
  is never rewritten (409 / skipped). Retention scrubs them even when the topic's own retention already removed the
  general rows. If retention's wait for a running drain fallback is interrupted (shutdown), its compaction locks are
  released when the task ends, not before.
- **General rows deleted, entity rows kept** (topic retention, `POST /cassettes/topics/{topic}/truncate`): any delete
  of general rows that leaves entity rows clears those entity rows' metadata, in the same transaction, before the
  DELETE (`EntityRowsScrub.scrubForGeneralDelete`). Otherwise those messages would drop out of both arms of entity
  lanes on the topics source: arm I has no general row, and arm F skips entity rows with a compatible stamp. With the
  defaults (topics 90 days, entity types 365) that is every message between the two cutoffs.
  - Truncate clears every entity row of the topic.
  - Topic retention clears the topic's entity rows recorded before the cutoff. It also clears the rows recorded at or
    after the cutoff whose own general copy is deleted. The recorder writes a batch's general rows before its entity
    rows, so an entity row's copy is the latest general copy recorded no later than it. A message re-recorded after
    the cutoff keeps its newer copies' metadata.
  - Only rows with metadata are touched, so a repeat run issues no UPDATE.
  - The entity types holding such rows are locked first: retention skips the topic this run if one is busy; truncate
    answers 409. An unlocked table with such rows is refused.
  - Topic retention uses retention's own connection, with conflict retry, then the drain fallback.
  - Truncate now runs its lake work on the write channel's drain, like the GDPR delete: conflict retry, then 409; 503
    if it hasn't started within 30 s. It no longer holds the shared connection's monitor.
  - Cost (`-Djoxette.perf=true -Dtest='RetentionScrubTest#cost_topic*'`, local disk): one year of 1M messages, all
    routed to an order, topic retention 90 days deleting ~753k general rows. The first run takes about 714 ms
    (unindexed baseline 347 ms); the repeat run about 97 ms with no UPDATE.
- **Not covered: entity rows deleted, general rows kept by an entity truncate.** `POST
  /cassettes/entities/{type}/truncate` leaves general rows whose `metadata.entities` name the truncated type.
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
