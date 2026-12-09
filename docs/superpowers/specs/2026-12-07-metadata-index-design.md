# Ingest-time metadata index: design

Date: 2026-12-07. Status: design, not implemented. Amended 2026-12-08: the index also records which matcher matched
(`matched`, section 3), matcher labels are optional names (4.5), and the timeline gains a `matcher:<type>` dimension
(8.8).

Inputs: `.superpowers/sdd/variant-index-experiment.md` (DuckDB 2.0.1 / duckdb_jdbc 2.0.1.0, ducklake `08089b16dc`),
`.superpowers/sdd/entity-type-perf-findings.md`, `docs/stream-timeline.md`, and the recording, config and timeline code
as of commit `bb96f22`.

## 1. Goal

Fill the `metadata VARIANT` column, which every general and entity cassette table already has and which is always
`NULL` today, at recording time with a small, typed, shredded index of each message:

- the id of every entity type the message is routed to,
- the stable id of the matcher that produced each of those entity ids, and
- a per-topic list of configured "indexed fields" (from the value, a header or the key), with declared types.

Readers, the stream timeline first, use these values instead of decoding `kafka_value` or probing entity tables with
`EXISTS`, whenever the row's config stamp says the stored value is the one the current config would produce. Rows
without a usable stamp fall back, row by row, to what the timeline does today. The user sees no new syntax for
existing dimensions; the one addition is the `matcher:<type>` dimension (8.8), which only the index can answer.

What this buys, given the experiment:

- JSON and header dimensions stop decoding `kafka_value` for every row in the window.
- `entity:<type>` lanes, filters and `find` on topic sources stop running `EXISTS` / `NOT EXISTS` against the entity
  table. That includes `only:entity:<type>:(none)`, which today is a bucket-less `NOT EXISTS`.
- Equality and range filters on indexed values get Parquet row-group skipping (`=`, `>`, `BETWEEN` were measured).
  Whole-file skipping does not happen yet: DuckLake writes the per-field stats to `ducklake_file_variant_stats` but
  its planner doesn't use them in `08089b16dc`. When it starts to, this design benefits without changes.
- Event attribution comes from the ingest-time routing, which fixes the "Entity attribution uses today's routing
  config, even for older records" limit in `docs/stream-timeline.md` for stamped rows.

## 2. Non-goals

- No backfill of existing rows in v1. Section 12 sketches an optional one.
- No new timeline syntax except the `matcher:<type>` dimension (8.8), and no new filter operators. Range filters on typed fields are possible in ad-hoc SQL but are
  not exposed by the timeline in v1.
- No change to entity cassette tables' role: per-entity history still comes from `lake.main.entity_<type>`. Their
  `metadata` column is filled too (section 5.6), but the tables, their partitioning and their sort order stay as they are.
- No compaction or inlining changes. File fan-out on entity tables is a separate change (see the perf findings).
- No UI for creating matchers or indexed fields. That is a separate brainstorm. Section 6.4 lists only the API it needs.
- No indexing of `kafka_value` paths with Jayway's full JSONPath dialect. Indexed fields use the timeline's
  `$.a.b[0]` path subset (section 6.2). Entity matchers keep Jayway.

## 3. Data shape

One VARIANT object per row:

```json
{
  "entities": { "fixture": "13375450", "market": "m-991" },
  "matched":  { "fixture": 42, "market": 7 },
  "fields":   { "status": "LIVE", "sportId": 10, "inPlay": true },
  "stamp":    "9f2c4e1a07b3d6e5",
  "skipped":  ["status"]
}
```

| Key | Type | Present when | Meaning |
|---|---|---|---|
| `entities` | object, `VARCHAR` per member | the topic has at least one entity type mapped and applied by the router | entity type → id, exactly the id the router wrote to `entity_<type>` for this message. A type with no id for this message is `NULL` (section 5.4). At most one id per (message, type). |
| `matched` | object, `BIGINT` per member | whenever `entities` is | entity type → the `entity_source_matchers.id` of the matcher whose id won for this message (section 5.4): the matcher's stable numeric id, never its ordinal or label. `NULL` when the type's `entities` member is `NULL`; the converse is enforced only one way: an id without a matcher id is allowed (a preview candidate, 5.4), so ingest must always supply matcher ids for routed entities. |
| `fields` | object, member type = declared type | the topic has at least one indexed field | field name → typed value. `NULL` when the source has no value. |
| `stamp` | `VARCHAR`, 16 lower-case hex characters | always, when `metadata` is not `NULL` | the config stamp (section 7) of the rules that built this row |
| `skipped` | `VARCHAR[]` | only when non-empty | names of indexed fields whose stored value is not a faithful copy of the source (coerced, nulled, non-scalar, too long). Readers never substitute a skipped field (section 8.1). |

`metadata` stays SQL `NULL` when the topic has no entity rules applied and no indexed fields, so topics that don't use
the feature pay nothing.

Names:

- Entity types already match `[a-z][a-z0-9_]{0,63}` wherever they reach SQL (`StreamLimits.ENTITY_TYPE`).
- Indexed field names must match `[a-z][a-zA-Z0-9_]{0,62}`. They are unique per topic. In SQL they are always
  written double-quoted (`metadata.fields."sportId"`), so case is preserved.
- `entities` and `fields` are separate namespaces: a field can be called `fixture` even when an entity type is.
  `matched` has the same keys as `entities`.
- `matched` is built like every other member, typed: the `from_json` schema declares each of its members `BIGINT`
  (section 5.2), so it shreds with stats like a `long` field.

Declared types and how they are built (the experiment showed only declared types shred; JSON numbers cast with
`::JSON::VARIANT` don't):

| Declared type | `from_json` schema type | Stats (experiment) |
|---|---|---|
| `string` | `VARCHAR` | yes |
| `long` | `BIGINT` | yes (`sql/13_int64.sql`) |
| `double` | `DOUBLE` | yes |
| `boolean` | `BOOLEAN` | yes |
| `timestamp` | `TIMESTAMP` (UTC, naive) | yes |

`TIMESTAMP` rather than `TIMESTAMPTZ` because the experiment verified shredding for `timestamp` only. Values are
normalised to UTC before writing. Section 14 lists `TIMESTAMPTZ` as an open question.

## 4. Matcher model change

### 4.1 Today

- `entity_source_mappings` is a per-(entity type, topic) header: `id` PK, `UNIQUE (entity_type, topic)`, plus `mode`.
  It stays one row per pair; that part is correct.
- The matchers are already a list, in `entity_source_matchers`, but:
  - `UNIQUE (entity_type, topic, message_type)` makes `message_type` the matcher's identity. Two matchers with the same
    label (one message type with the id in two places, e.g. old and new schema versions) are impossible.
  - Order is implicit: `ORDER BY topic, id`. `addEntityMatcher` upserts on `message_type`, so editing a matcher keeps
    its old position, and there is no way to reorder short of replacing the whole list.
  - `DELETE /entities/{type}/sources/{topic}/matchers/{messageType}` addresses a matcher by its label.
- `MessageRouter.matchEntry` already stops at the first matcher that yields an id. It never looks at later matchers.

### 4.2 New schema

`entity_source_matchers` gets an explicit `ordinal` and loses the `message_type` uniqueness:

```sql
CREATE TABLE entity_source_matchers (
    id            INTEGER PRIMARY KEY DEFAULT nextval('seq_entity_source_matchers'),
    entity_type   VARCHAR NOT NULL,
    topic         VARCHAR NOT NULL,
    ordinal       INTEGER NOT NULL CHECK (ordinal >= 0),
    message_type  VARCHAR,                       -- the matcher's optional name (4.5); NULL = keep the general row's label
    id_source     VARCHAR NOT NULL DEFAULT 'value' CHECK (id_source IN ('key', 'value', 'header')),
    id_expression VARCHAR,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (entity_type, topic, ordinal)
);
```

- `id` is the matcher's stable identity for the API. `ordinal` is its 0-based position; positions are dense
  (`0..n-1`) after every write.
- `message_type` becomes optional. With `NULL`, the entity row's `message_type` is the general row's label from
  `topic_message_type_matchers` (today that column would be the matcher's label; nothing else changes). Its intended
  meaning is the matcher's **name** (4.5): it identifies the message shape the matcher handles.
- Evaluation: matchers for a (type, topic) run in `ordinal` order; the first one that yields a non-blank id wins. That
  id is the entity's id for the message. A matcher that throws (bad JSON) counts as "no id" and evaluation continues,
  as today.

### 4.3 Migration

DuckDB can't drop a `UNIQUE` constraint with `ALTER`, so the table is rebuilt once. `SchemaManager.createConfigTables`
runs it when `entity_source_matchers` has no `ordinal` column (`information_schema.columns`), in one transaction on
the shared connection inside `synchronized(duckDB)`:

```sql
CREATE TABLE entity_source_matchers_v2 (...as above...);
INSERT INTO entity_source_matchers_v2
  SELECT id, entity_type, topic,
         row_number() OVER (PARTITION BY entity_type, topic ORDER BY id) - 1,
         message_type, id_source, id_expression, created_at
  FROM entity_source_matchers;
DROP TABLE entity_source_matchers;
ALTER TABLE entity_source_matchers_v2 RENAME TO entity_source_matchers;
```

Existing order (by `id`) becomes the explicit order, so routing doesn't change. `id`s are kept, and the sequence
continues from where it was.

### 4.4 REST API

Paths are under `/v1` (the `WebConfig` prefix).

| Method | Path | Change |
|---|---|---|
| `GET` | `/entities/{type}/sources` | Each matcher gains `id` and `ordinal`; the list is in `ordinal` order. |
| `POST` | `/entities/{type}/sources` | Unchanged body; the `matchers` list order is the evaluation order. |
| `PUT` | `/entities/{type}/sources/{topic}/matchers` | **New.** Replaces the ordered list: `[{id?, messageType?, idSource, idExpression}]`. An entry with an `id` keeps it, one without gets a new one. This is also the reorder operation. |
| `POST` | `/entities/{type}/sources/{topic}/matchers` | Body gains optional `position` (0-based, default: append). `messageType` is no longer required. No more upsert on `messageType`: it always inserts. |
| `PATCH` | `/entities/{type}/sources/{topic}/matchers/{id}` | **New.** Changes `messageType`, `idSource`, `idExpression` in place; position kept. |
| `DELETE` | `/entities/{type}/sources/{topic}/matchers/{id}` | **New**, by numeric id. The remaining ordinals are renumbered. |
| `DELETE` | `/entities/{type}/sources/{topic}/matchers/{messageType}` | Deprecated, kept for one release. A non-numeric path segment is treated as a label: deletes the single matcher with that label, `409 ERR_CONFLICT` if several have it, `404` if none. |

Every write reloads the router (as today) and, through it, registers a new config stamp (section 7.3).

Validation: at most 32 matchers per (type, topic) (`400 ERR_VALIDATION`). Exact duplicates (same source and
expression twice for one pair) are a `400`: the second can never win and never conflict.

### 4.5 Bootstrap YAML and UI

- `joxette.bootstrap.entities[].sources[].matchers` keeps its shape; its list order becomes `ordinal`. `messageType`
  becomes optional. Seeding inserts `ordinal` = list index.
- The current entity source editor in the UI (`ui/src/api/client.ts` types, the sources form) shows matchers in
  `ordinal` order and must stop treating `messageType` as the key: it uses `id` for delete and edit, and `PUT …/matchers`
  for reorder. Drag-to-reorder uses `@atlaskit/pragmatic-drag-and-drop` (project rule), but the editor redesign itself is
  the separate brainstorm; v1 only has to keep the existing form working with the new keys.
- **Matcher labels are names.** A matcher's label (`messageType`) is an optional **name** that identifies the message
  shape the matcher handles (for example "marketSet shape"), separate from the general row's message type. It is not
  identity (that is `id`) and not evaluation order (that is `ordinal`). The UI presents it as the matcher's name: the
  editor's column and form field are "Name", an unnamed matcher shows as `#<position>` (1-based), and the timeline's
  `matcher:<type>` dimension (8.8) shows names. Renaming a matcher never invalidates stored data: labels are not part of
  the config stamp (7.1) and readers resolve names when they read (8.8).

### 4.6 Compatibility for existing clients (one release)

Release A keeps today's matcher endpoints working so existing clients (the current UI tagging-rule and entity source
screens, scripts) don't break while they move to id-based calls:

- `POST …/matchers` with a `messageType` that exactly one existing matcher of the pair already has **updates that
  matcher in place** (today's upsert), and logs a deprecation WARN; with no match it appends, with several it is a
  `409 ERR_CONFLICT`. From the release after A, `POST` always inserts.
- `DELETE …/matchers/{messageType}` stays as described in 4.4.
- `GET` responses only add fields (`id`, `ordinal`); nothing is renamed or removed. In particular the matcher's name
  stays in the API field `messageType` in this release; a `name` alias may be added by a later UI/API task, and only
  if it is cheap. Entity cassette rows keep getting the matcher's label in `message_type` exactly as today: no change
  to stored entity data or routing.
- The migration (4.3) keeps the existing matchers in their current evaluation order (today's implicit `id` order), so
  routing results are unchanged by the upgrade.
- Each deprecated path carries `Deprecation: true` and a `Link` to the replacement, and is listed in the release notes.

## 5. Ingest path

### 5.1 Where

Everything happens in `TopicRecorder.buildWriteBatch`, inside the existing `joxette.route` observation and before
anything is enqueued on the write channel. No I/O; the drain VT only binds one more parameter per row.

1. `buildWriteBatch` takes **one** routing snapshot for the whole batch: `MessageRouter.snapshot()` returns the
   current immutable `RoutingTables` (today `route()` re-reads the volatile field per message, so a reload can split a
   batch across two configs). The snapshot carries, per topic, the precomputed `TopicIndexPlan`: the entity rules,
   indexed fields, `from_json` schema string and stamp. One batch therefore has one stamp.
2. Per message, the router parses the value **once** (section 5.3) and runs, against that one parse:
   topic message-type matchers, entity matchers (with the conflict check, section 5.4) and indexed fields (5.5).
3. The result is an `IndexedMetadata` (entities map, matched map of winning matcher ids, fields map with typed Java
   values, skipped list) plus its JSON text, attached to the `RouteDecision`.
4. `WriteBatch` gains the batch's `TopicIndexPlan` (for the schema string) and, per general record and per entity item,
   the metadata JSON text (or `null`). `CassetteRecordingBus` gets the `IndexedMetadata` objects for follow parity
   (section 8.6).

### 5.2 Typed construction and batching

Both writers replace the `NULL` literal in the row tuple with

```sql
from_json(?, '<schema>')::VARIANT
```

bound with `ps.setString(json)`, where `<schema>` is the batch's constant schema, for example

```json
{"entities":{"fixture":"VARCHAR","market":"VARCHAR"},
 "matched":{"fixture":"BIGINT","market":"BIGINT"},
 "fields":{"status":"VARCHAR","sportId":"BIGINT","inPlay":"BOOLEAN"},
 "stamp":"VARCHAR","skipped":"VARCHAR[]"}
```

- The schema literal is built from validated names and fixed type keywords only, so inlining it in SQL is safe. The
  JSON text per row is always a bound parameter.
- Java writes JSON literals of the declared type (numbers as numbers, booleans as booleans, timestamps as
  `"2026-12-07 10:00:00.123456"`). `from_json` then yields typed members, and the cast to VARIANT shreds every member
  with stats. `?::VARIANT` (stores a `VARCHAR` scalar) and `?::JSON::VARIANT` (numbers unshredded) are not used.
- A batch whose plan is empty binds `NULL` (`ps.setNull`), so the statement shape stays one parameter per row.
- One parameter per row was chosen over a typed struct literal with one parameter per member
  (`{'fields': {'sportId': CAST(? AS BIGINT)}}::VARIANT`): with 16 fields and 10k-row batches that would be
  ~250k bound parameters per statement. The struct form is the fallback if benchmarks show `from_json` dominating
  (section 13).

### 5.3 Parse once

Today every matcher calls `JsonPath.read(String)`, which parses the whole value each time, and the topic
message-type matchers parse it again. The new router parses the value at most once per message:

- Jackson `JsonNode` tree, built with `StrictDuplicateDetection` on. Jayway's `JsonPath.parse(...)` is configured with
  the Jackson JSON provider over the same tree, so entity matchers (Jayway) and indexed fields (simple paths) share it.
- The parse is lazy: a message whose topic has only key/header rules is never parsed.
- A value that is not valid UTF-8 JSON yields no value-source ids and no value-source fields (all absent, nothing
  skipped). This matches `TRY(json_extract_string(TRY(decode(kafka_value)), …))`, which is `NULL` for such rows.
- A duplicate key anywhere in the document fails the parse: value-source entity matchers see "no id" (as a thrown
  extraction does today) and every value-source indexed field is listed in `skipped`, because DuckDB and Jackson may
  disagree on which duplicate wins.

This is also what makes the conflict check affordable: a later matcher costs one path evaluation on a parsed tree, not
another parse.

### 5.4 Entity ids and the conflict check

For each entity type mapped from the topic (and applied by the router on this node), matchers run in `ordinal` order.
The first non-blank id wins and becomes both the `EntityRoute` (unchanged) and `metadata.entities.<type>`. The id string
is exactly what `EntityIdExtractor` produces today (Jayway result `toString()`), so it equals `entity_<type>.entity_id`.
The winning matcher's stable `id` (4.2) becomes `metadata.matched.<type>`, written as a JSON integer. A matcher without
an id (only possible in a preview candidate, 6.4) leaves the member `NULL`. Conflicts (below) never change `matched`.

Conflict check: after the winner, later matchers for the same (type, topic) are evaluated too, according to
`joxette.index.conflict-check`:

| Mode | Behaviour | Cost | Detects |
|---|---|---|---|
| `all` (default) | later key, header and simple-path value matchers (the shared-parse allow-list, `EntityIdExtractor.isTreeEvaluable`) on every message; other value matchers (deep scans, filters, functions, wildcards) on the `sampled` cadence | one lookup per cheap later matcher on the shared parse (no re-parse); an expensive one costs a re-parse and walk on 1 message in `conflict-sample-every` | every conflict between cheap matchers; conflicts involving an expensive later matcher when frequent |
| `sampled` | later matchers on 1 message in `conflict-sample-every` (default 64), chosen by `offset % n == 0`, so it is deterministic and spread over partitions | 1/n of the above | conflicts that are frequent; a rare one can go unseen |
| `off` | never | none | nothing |

`all` is the default because the parse-once change removes the expensive part for paths the shared tree can answer.
"No re-parse" holds for the common case only: a simple path whose value on the shared tree is `null`, a float or an
object/array, and a value that is invalid JSON or has duplicate keys, fall back to Jayway on the raw value (a re-parse
per such matcher) so the decision stays identical to today's extractor.
A later matcher the tree can't answer (Jayway deep scans like `$..id` are linear in document size, and they re-parse
the value) runs in `all` mode only on the `sampled` cadence: the same `offset % conflict-sample-every == 0` rule and the
same `n`. Finding the winner is unchanged: deciding matchers always run, whatever their expression. `sampled` applies
the cadence to every later matcher, for topics with many matchers or very large values. The mode is global, not per
topic, in v1.

A conflict is a later matcher that yields a non-blank id **different** from the winner. The same id again is not a
conflict, and a later matcher that throws is ignored (not logged, not counted: the first-match semantics already
tolerates it). On a conflict:

- counter `joxette.entity.matcher.conflicts` with tags `entity_type` and `topic` only (no ids, no ordinals: cardinality
  rules), incremented once per (message, type) however many later matchers disagree;
- a WARN rate-limited to one per (entity type, topic) per `joxette.index.conflict-warn-interval` (default 60 s), naming
  topic, partition, offset, the winning and conflicting matcher ordinals and ids, and the number of conflicts
  suppressed since the previous WARN.

The first match always wins; nothing about routing changes.

### 5.5 Indexed fields

Per topic, an ordered list of at most `joxette.index.max-fields-per-topic` (default 16, upper bound 32) fields:

| Attribute | Values |
|---|---|
| `name` | `[a-z][a-zA-Z0-9_]{0,62}`, unique per topic |
| `source` | `value` (path into the JSON value), `header` (header name), `key` (whole key; no expression) |
| `expression` | `value`: a path in the timeline's subset (`FieldPath`: `$.a.b[0]`, depth ≤ 6); `header`: a header key matching `[A-Za-z0-9._-]{1,128}` |
| `type` | `string`, `long`, `double`, `boolean`, `timestamp` |

Extraction mirrors what the timeline reads, so substitution is exact (section 8.1):

- `value`: the path is walked on the Jackson tree with the same semantics as `json_extract_string`. Missing path or
  JSON `null` → `NULL`.
- `header`: the first header with that key, as the stored header text (UTF-8, or standard base64 for non-UTF-8 bytes,
  the same rule as `CassetteBatchWriter.headersToStructLiteral`), so it equals `headers_get(headers, k)`.
- `key`: the key text as stored (`KEY_TEXT`).

Coercion to the declared type; every non-faithful outcome is counted (section 10) and puts the field in `skipped`:

| Declared | Accepted as-is | Coerced (value kept, listed in `skipped`) | Becomes `NULL` (listed in `skipped`) |
|---|---|---|---|
| `string` | JSON string; JSON number (its raw token text, exactly what `json_extract_string` returns); `true`/`false`; header and key text | – | object or array (`non_scalar`); text over 1024 characters (`too_long`) |
| `long` | JSON integer token in the `BIGINT` range | JSON string matching `-?[0-9]{1,19}` in range | anything else (`invalid`) |
| `double` | JSON number | JSON string that parses as a finite double | anything else, NaN, ±Infinity (`invalid`) |
| `boolean` | `true` / `false` | strings `"true"` / `"false"` (case-insensitive) | anything else (`invalid`) |
| `timestamp` | ISO-8601 string with offset or `Z`, normalised to UTC | ISO-8601 local date-time (read as UTC); JSON integer as epoch milliseconds | anything else (`invalid`) |

A missing source value is just `NULL`, never skipped. The 1024-character cap matches the timeline's filter value cap.

### 5.6 Entity table rows

An entity row gets the same metadata text as the message's general row: it is computed once per message, before
fan-out. Cost: the entity tables grow by the same +14–26 % (3–10 members) as the general tables. In return
`entityType=` and `entity=` sources get indexed fields, `entity:<other type>` filters on them stop probing the other
type's table, and the stamp lets readers partition rows exactly (section 8.3).

### 5.7 Cost bounds

- Topics with no rules and no fields: zero added cost (no parse beyond today's, `NULL` bound).
- Per message: at most one JSON parse (often fewer than today), one path evaluation per matcher and per field, one
  small JSON serialisation (Jackson, into a reused `StringBuilder`).
- Per row on write: from the experiment, +15–30 % write time with 3 members on the multi-row `VALUES` path; the SQL-only
  measurement was 27 → 62–71 ms per 10k rows at 10 members and ~265 ms at 50. The 16-field default cap plus a handful of
  entity types keeps a topic under ~25 members. `joxette.index.max-members` (default 32) caps entities + fields per
  topic; config that would exceed it is rejected with `400`. The cap counts configured rules: each entity type also
  adds its `matched` member, so a row has up to 2 × entity types + fields physical members (one small `BIGINT` each).
- Size: +14 % (3), +26 % (10), +64 % (50 members) on top of NULL metadata. `metadata` is not in
  `skip_stats_columns` (VARIANT can't be).

## 6. Configuration

### 6.1 Tables (plain DuckDB, next to the other config tables)

```sql
CREATE TABLE IF NOT EXISTS topic_indexed_fields (
    topic       VARCHAR NOT NULL,
    name        VARCHAR NOT NULL,
    ordinal     INTEGER NOT NULL,
    source      VARCHAR NOT NULL CHECK (source IN ('key', 'value', 'header')),
    expression  VARCHAR,
    type        VARCHAR NOT NULL CHECK (type IN ('string', 'long', 'double', 'boolean', 'timestamp')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, name),
    UNIQUE (topic, ordinal)
);

CREATE TABLE IF NOT EXISTS metadata_index_stamps (
    stamp         VARCHAR PRIMARY KEY,          -- 16 hex chars
    topic         VARCHAR NOT NULL,
    config        JSON    NOT NULL,             -- the canonical document that was hashed
    first_used_at TIMESTAMPTZ NOT NULL
);
```

Deleting a topic or entity type never deletes stamps: rows carrying them stay in the lake.

### 6.2 Validation rules

- Field count and member caps (5.5, 5.7); name and expression syntax as in 5.5.
- **Type stability.** Changing the declared type of an existing field name is a `409 ERR_CONFLICT`. A different
  member type in another file under the same name poisons that field's stats in every file merged with it (experiment,
  "Merge of mixed files"). Use a new name; the old one can be deleted.
- **Cross-topic type consistency.** Entity tables mix topics. Every topic mapped to an entity type must declare a given
  field name with the same type, else `409`, for the same reason.
- An expression for `source: value` must parse as a `FieldPath`. Jayway-only syntax (filters, wildcards, `..`) is a
  `400`.

### 6.3 Bootstrap YAML

```yaml
joxette:
  bootstrap:
    topics:
      - topic: "feed.betgenius.fixture.v1"
        mode: "both"
        indexed-fields:
          - { name: status,  source: value,  expression: "$.status",          type: string }
          - { name: sportId, source: value,  expression: "$.fixture.sportId", type: long }
          - { name: typeId,  source: header, expression: "__TypeId__",        type: string }
  index:
    enabled: true
    conflict-check: all            # all | sampled | off
    conflict-sample-every: 64
    conflict-warn-interval: 60s
    max-fields-per-topic: 16
    max-members: 32
```

As with all bootstrap config, it is seeded only when the config tables are empty; afterwards the REST API is the
source of truth.

### 6.4 REST API (all under `/v1`)

| Method | Path | Description |
|---|---|---|
| `GET` | `/topics/{topic}/index` | `{enabled, stamp, fields: [...], entities: [{type, matchers: [...]}], variantShredding}` — the effective plan; matchers carry `id` |
| `PUT` | `/topics/{topic}/index/fields` | Replace the ordered field list (also reorders) |
| `POST` | `/topics/{topic}/index/fields` | Add one field (optional `position`) |
| `PATCH` | `/topics/{topic}/index/fields/{name}` | Change `source`/`expression` (not `type`, section 6.2) |
| `DELETE` | `/topics/{topic}/index/fields/{name}` | Remove one field |
| `GET` | `/topics/{topic}/index/stamps` | Stamp history: `[{stamp, firstUsedAt, config}]`, newest first |
| `POST` | `/topics/{topic}/index/preview` | See below |

Needed by the matcher-UI brainstorm, and in scope here only as API:

- `POST /topics/{topic}/index/preview` evaluates a candidate config (body: `{fields?, entities?: {<type>: [matchers]}}`,
  defaulting to the current config for anything omitted; a candidate matcher may carry the `id` of an existing matcher,
  which keeps its identity in `matched` and in the stamp) against either supplied messages (`messages: [{key, value,
  headers}]`, ≤ 100) or the newest `sample` recorded messages of the topic in a window (`from`, `to`, `sample` ≤ 2000,
  read on the timeline's `streamsDuckDbConnection` pool). Per message it returns `{partition, offset, timestamp,
  entities, matched, fields, skipped, conflicts: [{type, winnerOrdinal, winnerId, ordinal, id}]}` and in total per-matcher hit
  counts, per-field skip counts and the stamp the candidate would get. Nothing is written. It supersedes
  `POST /matchers/preview`, which stays for single-expression checks.
- `GET /v1/timeline/record` gains `metadata` (the stored `entities`, `matched`, `fields`, `stamp`, `skipped`, or `null`), so a
  timeline can show what was indexed for an event next to its value.

## 7. Config stamp

### 7.1 What is hashed

A canonical JSON document per topic, with sorted keys and no insignificant whitespace:

```json
{
  "algo": 1,
  "topic": "feed.betgenius.fixture.v1",
  "entities": [
    {"type": "fixture", "matchers": [
      {"expression": "$.fixtureId", "id": 42, "source": "value"},
      {"expression": "$.fixture.id", "id": 43, "source": "value"}]}
  ],
  "fields": [
    {"name": "sportId", "source": "value", "expression": "$.fixture.sportId", "type": "long"},
    {"name": "status",  "source": "value", "expression": "$.status",          "type": "string"}
  ]
}
```

- `entities`: the entity types whose rules the router applies to this topic on this node, sorted by type, each with
  its matchers in `ordinal` order. A topic whose mode doesn't write entities, or a node whose router doesn't extract
  them, hashes `"entities": []`. Each matcher includes its stable `id`, because `matched` stores it: a stamp pins the
  id → (position, source, expression) mapping, so replacing a matcher by a new one with the same expression is a new
  stamp. Matcher `messageType` labels (names) are excluded: they don't affect stored metadata, so renaming a matcher
  keeps the stamp and readers resolve names at read time (8.8).
- `fields`: sorted by name (the field `ordinal` is display order and doesn't affect values).
- `algo`: the extraction-semantics version, a constant in code. It is bumped whenever the Java extraction or
  coercion behaviour changes in a way that could change a stored value (for example the number-text rule), which
  invalidates every older stamp's fields at once.
- Not hashed: topic mode, message-type matchers, retention, buckets.

`stamp` = the first 8 bytes of SHA-256 over the UTF-8 canonical document, as 16 lower-case hex characters. The
registry's primary key catches a collision: registering a stamp that exists with a different `config` fails that
topic's registration loudly rather than silently aliasing. The topic then records without metadata until a reload
registers its stamp (section 7.3); other topics are unaffected.

### 7.2 Why per-topic and content-addressed

Nodes compute the same stamp from the same config without coordination (catalog-mode clustering), reverting a change
returns to the old stamp, and the general table is per topic anyway. In entity tables, which mix topics, the topic in
the hash keeps stamps distinct.

### 7.3 Registration and lifecycle

`MessageRouter.reload()` builds the new snapshot, computes each topic's stamp, inserts unknown stamps into
`metadata_index_stamps` (`ON CONFLICT DO NOTHING`, on the shared connection inside `synchronized(duckDB)`, like every
config write) and only then publishes the snapshot. A stamp therefore always exists in the registry before any row
carries it.

Failures are isolated per topic, never per reload. If a topic's plan can't be built (for example an entity type the
index can't name, which the entity API allows) or its stamp can't be registered (a collision or a failed insert), that
topic routes with the new config exactly as it would without the index, but writes no metadata and no stamp: its rows
get `NULL` metadata. Each such reload counts `joxette.index.plan.failures{topic, reason=invalid|stamp}` (it counts
reloads, not messages) and logs a WARN at most once per topic per 10 minutes. Every other topic publishes its new plan
in the same snapshot. The invariant holds unchanged: a stamp exists in the registry before any row carries it. Stamps
confirmed in this process aren't registered again on later reloads (stamps are never deleted from the registry), so
periodic reloads write nothing when the config is unchanged; a failed registration is retried on the next reload.
Reload listeners (reader caches) run after the snapshot is published, each isolated: one that throws is logged and
doesn't stop the others or fail the reload.

Readers cache the registry (one small table) and refresh on config change events and on a 30 s timer. An unknown
stamp in a row (written by another node moments ago) is treated as not compatible, which is always safe: the reader
falls back.

### 7.4 Compatibility per dimension

Readers don't require "stamp = today's stamp" literally; they require that the stamp's config produces the same value
for the dimension being read. That keeps the binding intent (only trust a value the current config would produce)
without invalidating every row when an unrelated field is added.

- **Indexed field `name`, used for a dimension D on topic t:** compatible stamps = stamps of t whose config has a field
  with D's source and expression (any name) and the same `algo`; the reader uses that field's name in each stamp. A
  change of expression or a bumped `algo` drops older stamps out of the set; adding or removing other fields does not.
- **Entity type T on topic t:** compatible stamps = stamps of t whose config includes T at all, regardless of its
  matchers. The metadata id was written by the same evaluation that wrote `entity_<T>`, so it is exactly what the
  entity-table `EXISTS` reads today. Requiring today's matchers instead would push older rows to the fallback, which
  for attribution is today's-config extraction: the limit this design removes.
- **Matcher of entity type T on topic t (`matcher:<T>`, 8.8):** the same set as the entity type: stamps of t whose
  config includes T. `matched.T` was written by the same evaluation, and matcher ids are global and stable, so any such
  stamp's value is valid; the stamp's config says where that id stood (its ordinal) when the row was written.

A row is used from the index for a set of dimensions only when its stamp is compatible for all of them and none of the
field dimensions is in its `skipped` list (section 8.1).

## 8. Read path

All of this is in `com.joxette.timeline` (`StreamSql`, `StreamService`, `StreamFollowService`, `EventValues`). Nothing
changes in URLs, parameters or response shapes except the two additions in 6.4, the `indexed` hints in 8.4 and the
`matcher:<type>` dimension with its `/timeline/matchers` lookup (8.8).

### 8.1 Which dimensions substitute

A query dimension D maps to an index member when:

| Dimension | Index member | Condition |
|---|---|---|
| `json:<path>` | `metadata.fields."<name>"` | a field with `source: value`, the same canonical path, type `string`, `long` or `boolean` |
| `header:<key>` | `metadata.fields."<name>"` | a field with `source: header`, the same key, type `string` |
| `key` (filters, find) | `metadata.fields."<name>"` | a field with `source: key`, type `string` |
| `entity:<type>` | `metadata.entities.<type>` | always, if a compatible stamp exists (7.4) |

`double` and `timestamp` fields never substitute for a timeline dimension: dimensions compare text, and their
canonical `VARCHAR` rendering (`1e+21`, `2026-12-07 10:00:00`) differs from the JSON text the decode path returns. A
`long`/`boolean` field substitutes because, for a non-skipped value, `CAST(x AS VARCHAR)` equals
`json_extract_string`'s text by construction: a coerced value (a JSON string `"05"` stored as `5`) is in `skipped`.

The SQL value expression of a substituted dimension is `CAST(metadata.fields."<name>" AS VARCHAR)` /
`CAST(metadata.entities.<type> AS VARCHAR)`, written with chained dot access, never `variant_extract(m, 'a.b')` (a dotted
string is one key and silently matches nothing). Filters compare with a bound parameter, as today.

### 8.2 Arms: per-row fallback that keeps pushdown

For a query that uses at least one substitutable dimension, the `src` CTE becomes two arms over the same table(s),
which partition the rows exactly:

```sql
-- arm I: rows the index can answer for every substituted dimension of this query
SELECT ..., <indexed expressions> FROM t
 WHERE <window> AND CAST(metadata.stamp AS VARCHAR) IN (<S>) AND metadata.skipped IS NULL
UNION ALL
-- arm F: every other row, read as today
SELECT ..., <decode expressions> FROM t
 WHERE <window> AND NOT COALESCE(CAST(metadata.stamp AS VARCHAR) IN (<S>) AND metadata.skipped IS NULL, FALSE)
```

- `<S>` is the intersection of the compatible stamp sets of the query's substituted dimensions, over all source
  topics (stamps are per topic, so it is a union across topics). Stamps are bound parameters. If `<S>` is empty, arm I
  is omitted and the query is today's query.
- Where stamps name the field differently (a field renamed with the same definition), arm I is split per name group;
  in practice there is one group.
- The `metadata.skipped IS NULL` test is coarse (any skipped field sends the row to arm F), which is correct and cheap:
  `skipped` is rare.
- Both arms project the same column list (`lane`, `colour`, filter values …), so the outer density, events and values
  SQL is unchanged. DuckDB pushes the outer equality filters through `UNION ALL` into arm I, where
  `CAST(metadata.fields."status" AS VARCHAR) = ?` reaches the Parquet reader and skips row groups. This pushdown is an
  assumption to verify with `EXPLAIN ANALYZE` in the tests (section 13); if it doesn't hold, the filters are written
  into each arm explicitly.
- On a window recorded entirely before the feature, arm I returns nothing, but it is **not free** (corrected after the
  C8 investigation): files written before the `metadata` members existed are never pruned, not even for
  `stamp IN (S)`, and DuckLake doesn't use `ducklake_file_variant_stats` to skip files, so every file in the window is
  opened and its metadata read (see 14 q10).

### 8.3 Entity dimensions on topic sources

Today an `entity:<type>` lane or colour on a topics source reads `lake.main.entity_<type>` instead of the general
tables (row per entity), and entity filters are `EXISTS` / `NOT EXISTS` probes. With the index:

- **Lanes / colour `entity:<T>` — DEFERRED.** *Requires general/entity stamp consistency, which v1 doesn't guarantee
  (entity_only history, a per-statement NULL-metadata fallback on one side only, entity truncate, entity-type delete,
  retry-duplicated entity rows). Future design: a per-topic "general retained since" watermark instead of rewrites.
  v1 keeps today's entity-table read for entity lanes and colour; the C4 code stays switched off
  (`StreamSql.withDeferredLanesFromGeneral()`, tests only) and the resolver never sets `lanesFromGeneral`.* The
  deferred design: arm I reads the **general** tables with `lane = metadata.entities.T`, dropping rows
  where it is `NULL` (as today, such events leave the view). Arm F reads `entity_<T>` as today, restricted to rows
  whose own `metadata.stamp` is not in `<S>`. Because general and entity rows of one message carry the same metadata
  (5.6), every message lands in exactly one arm. Rows written before the feature have `NULL` metadata in both tables and
  land in arm F. At most one id per (message, type) means one lane row per message in both arms.
- **`unattributed` (density) — DEFERRED with lanes from the general tables (same reason; v1 keeps today's
  `NOT EXISTS` count).** The deferred design: arm I rows with `metadata.entities.T IS NULL`, plus today's `NOT EXISTS` count over the
  general rows not in arm I.
- **Filters:** `only:entity:T:<id>` → arm I `CAST(metadata.entities.T AS VARCHAR) = ?`; `hide` → `IS DISTINCT FROM ?`;
  `only:entity:T:(none)` → `metadata.entities.T IS NULL`. Arm F keeps today's bucket-pruned `EXISTS` / `NOT EXISTS`.
  The expensive bucket-less `NOT EXISTS` disappears for indexed rows.
- **`find=entity:<id>`:** arm I `(metadata.entities.T1 = ? OR metadata.entities.T2 = ? …)` over the routed types; arm F
  today's `IN (SELECT … FROM entity_<T> WHERE bucket = …)`.
- **Per-copy semantics on indexed rows.** Arm I answers each copy of a message from that copy's own
  `metadata.entities`; today's probes (arm F) answer per message, from every copy's entity rows. The two agree while a
  message's copies were routed alike and its entity rows exist. Accepted divergences: copies of one message
  (same topic, partition, offset) routed to different ids (a matcher changed between delivery and redelivery, or offsets
  reset and re-recorded) match only their own id in arm I but every copy's id in arm F; a partial write (general row
  committed, entity row quarantined) leaves an indexed id with no entity row, which arm I still matches.
- **Removing entity rows keeps index and decode in agreement.** Every path that removes entity rows while general
  rows stay sets `metadata = NULL` on the general rows whose index names them (general rows only; entity rows are
  never rewritten), so those rows fall to arm F and its probes, which no longer find the removed entity rows. Exactly
  these paths scrub:
  - **GDPR entity delete** (C3b): the general rows at the deleted entity rows' positions, in the transaction of the
    entity delete (on the write channel's drain).
  - **Entity retention** (C3b): the general rows at the expiring entity rows' positions, in the transaction of the
    entity delete.
  - **Entity truncate** (C4 rework): the general rows at the deleted entity rows' positions that still name the
    type, decided on the snapshot of the transaction that deletes them (per topic, bounded by `kafka_timestamp`).
  - **Entity-type delete** (C4 rework): after the config delete and a local router reload, every general row naming
    the type (topics of its entity rows and mappings), with no time bound, before the DROP. Catalog-mode peers and
    in-flight batches can still write rows naming it afterwards (documented window; a repeat delete clears them).

  The entity truncate and the entity-type delete run on their own connection with commit-conflict retry, then 409.
  Deleting general rows (topic retention, topic truncate) scrubs nothing. See `docs/metadata-index.md`.
- **Event attribution** (`entity {type, id}` on topic-source events): from the row's `metadata.entities` when the
  stamp includes the type; otherwise `EntityAttributor` as today. The events query selects `metadata` (small) next
  to the raw columns it already reads for attribution. *As built (C5): the events statement selects
  `ix_stamp`/`ix_entities` from every row (from both arms, or from one scan when nothing else is substituted). A row
  answers from metadata only when its stamp is known and routes exactly the entity types the live router routes for
  its topic today (`MessageRouter.routedEntityTypes`; not the registry's newest stamp, which is wrong after a config
  revert, whose stamp keeps its old first use, or after a failed plan, whose rules have no registered stamp); it then
  takes the first type with an id in type order (the router's order) and judges entity dim chips of other types from
  the same map. Which stamps qualify is resolved once per request on the request's thread; the row mapper only looks
  stamps up. Any other row (NULL/scrubbed metadata, unknown stamp, a stamp from before a type was mapped or after one
  was unmapped) is judged whole by `EntityAttributor`. Same config, same answer, except the
  accepted per-copy divergence above; a stamp with the same types but different matchers answers with the ingest-time
  ids.*

**Deferred (v1 keeps today's probes on entity sources).** On entity sources (`entity=`, `entityType=`), dimensions of
the row's own type keep using `entity_id`; another type's entity dimension would use `metadata.entities.<other>` in
arm I and today's probe in arm F.

### 8.4 Per endpoint

| Endpoint | Change |
|---|---|
| `/timeline/density` | Arms for lanes, colour, hide/only filters (8.2, 8.3). `unattributed` per 8.3. |
| `/timeline/events` | Arms for filters and `find` (`json:`, `key:`, `entity:`; `text:` stays a decode). Dim chips always decode (v1, accepted deviation from the per-row `CASE WHEN <arm I condition> THEN <indexed> ELSE <decode> END` first planned here: identical results, and the chips are judged in the outer select over the page's rows only, so the index would save little). Entity dim chips of another type than the rows' table follow attribution (8.3). Attribution per 8.3. |
| `/timeline/values` | Arms for `dim` and filters; the top-values aggregation reads typed shredded columns in arm I. |
| `/timeline/fields` | Sampling is unchanged (it must discover paths that aren't indexed). Each path gains `indexed: {name, type}` when all source topics have a field for it and the newest stamp is compatible. |
| `/timeline/header-keys` | Unchanged scan; each key gains `indexed: {name}` likewise. |
| `/timeline/follow` | See 8.6. |
| `/timeline/range`, `/timeline/record` | Range unchanged; record gains `metadata` (6.4). |
| `/timeline/density`, `/events`, `/values`, `/follow` with `matcher:<type>` | Section 8.8. |
| `/timeline/matchers` | **New** (8.8): matcher id → name / position for a `matcher:<type>` dimension. |
| Replay, SOL, sequence matching | Unchanged in v1. |

### 8.5 Compatibility sets in the service

`StreamService` resolves, once per request, the dimensions it will substitute and their `<S>` from the cached stamp
registry and the current config. Requests are unaffected when `joxette.index.enabled=false` or the table's `metadata`
column isn't VARIANT (section 9): `<S>` is empty and the SQL is today's.

*As built (C5, `IndexReadResolver`):* reads are active only while `joxette.index.enabled` (default false) and
`joxette.index.read-enabled` (default **false** in release C, see 12) are both on, read per request; otherwise the registry is never loaded and
every statement is today's. With writes turned off, reads therefore stop using rows indexed earlier too (accepted:
answers are the same, only slower). On, nothing is read from the index unless every table the source reads is
in the registry's VARIANT tables. One members map per request: S is narrowed greedily, one candidate (field or entity
type) at a time, to stamps holding every substituted member under the same name (renamed fields fall back, v1); a
candidate that would empty S is left to decode. An index read gets stamps (arms) only when it substitutes a member or
an entity type; attribution alone needs no arms. Entity sources (`entity=`, `entityType=`) and entity lanes substitute
json/header/key dimensions from their entity table's `metadata`; their entity dimensions keep today's probes. The
registry refreshes every 30 s and after each local router reload (`MessageRouter.addReloadListener`).

### 8.6 Live parity (follow)

As built (C7). The recording bus records (`CassetteRecord`, `EntityRecord`) carry the message's metadata JSON
(`indexMetadata`) only for rows stored with non-NULL metadata (B3), so a record never claims an index its stored row
lacks.

- **Which stamps are trusted.** Each follow session uses an attribution set from `IndexReadResolver.attribution(src)`:
  the as-built trust rule of 8.3. A stamp is trusted only when the entity types it routes equal those the live router
  routes for its topic today (`MessageRouter.routedEntityTypes`). As in history, the set is empty unless every table the
  live records come from has a VARIANT `metadata` column: the general tables for a topics source (with or without entity
  lanes), the entity table for `entity=` / `entityType=`. Reads are active only while `joxette.index.enabled` and
  `joxette.index.read-enabled` are both on. When reads are off, the set is empty, the metadata isn't parsed, the registry
  is never loaded and events are identical to before.
- **json/header/key dimensions** (lanes, colour, filters, dim chips) keep decoding the record. A non-skipped indexed
  value equals the decoded text by construction, so the result is identical to history's arm I, and the session needs
  no field values.
- **Topic sources without entity lanes.** A record whose stamp is trusted takes its attribution (first type in type
  order), entity filters and entity dim chips from `metadata.entities`, restricted to the stamp's types. Otherwise
  (untrusted stamp, no metadata, unreadable metadata) the router (`resolveEntityRoutes`) decides, as before.
- **Entity sources and entity lanes.** Lane ids, and entity filters on other types, come from trusted metadata, else
  from the router. History reads both from entity tables, which hold ingest-time ids too. Dim chips on an entity type
  other than the rows' own are always judged by the router, as history judges them (`missesRoutedDim`).
- **Refresh rule.** The set is resolved when the session opens, on the request thread. A feed re-resolves it on its own
  virtual thread, while mapping a record, in two cases:
  - the stamp registry's generation moved: a local router reload invalidates the registry, and every load moves it;
  - the registry TTL (30 s) has passed since the last resolve.

  The check costs two volatile reads and one clock read. A re-resolve may load the registry through
  `StampRegistry.current()` (timeline duplicate connections) inline on that feed's thread. That happens at most once per
  invalidation or TTL, never per record, and never on the bus publish worker.
- **Staleness windows.** Two changes can take up to about one TTL before a session follows them: switching
  `read-enabled` at runtime, and a stamp another node has just registered. Until then those records fall back to the
  router, which is safe.
- **Accepted divergences.**
  - A live record on entity lanes whose stamp isn't (yet) trusted gets its lane id from the router, while history reads
    the entity table. This only happens in a reload race, because a live record normally carries the current router's
    stamp.
  - Partial writes: a record whose general or entity row was stored without metadata is followed by the router, while
    history reads whatever was stored.

### 8.7 Field suggestions endpoint (existing reader of `metadata`)

`GET /cassettes/topics/{t}/fields` and `/cassettes/entities/{type}/fields` (`FieldSuggestionsService`, used by the UI's
field autocomplete via `ui/src/api/client.ts`) list JSON keys found in the `metadata` column. Because `metadata` has
always been `NULL`, they return only the envelope fields today — a latent bug; they were meant to suggest message
fields. Once the index fills `metadata`, they would start suggesting `entities.*`, `fields.*` and `stamp` instead.
Release A therefore changes them to sample the message value (`TRY(decode(kafka_value))`, the same source and limits as
`/timeline/fields`) and never read `metadata`. Indexed fields, when useful to show, come from the index config API
(6.4), not from sampling `metadata`.

### 8.8 Matcher dimension (`matcher:<type>`)

A new timeline dimension shows which matcher produced each message's entity id, for example to see how the traffic of a
polymorphic topic splits across message shapes.

- **Syntax.** `matcher:<type>` is accepted wherever `entity:<type>` is: `lanesBy`, `colourBy`, and filter keys with
  `hide:`, `only:` and `dim:` (`only:matcher:fixture:42`). `<type>` is validated like `entity:<type>`
  (`StreamLimits.ENTITY_TYPE`). A filter value is a matcher id (decimal digits) or `(none)`; anything else is a
  `400 ERR_VALIDATION`. Lane, colour and value strings are matcher ids as text, so filters round-trip.
- **Where.** Only on topic sources (`topics=`); with `entity=` or `entityType=` (or a `matcher:` `dim` on `/values` over
  them) it is a `400`. It combines freely with other dimensions, including `entity:<type>` lanes.
- **Value.** `CASE WHEN CAST(metadata.stamp AS VARCHAR) IN (<S_T>) THEN CAST(metadata.matched."<type>" AS VARCHAR) END`,
  where `<S_T>` is the compatible set of 7.4 (bound parameters), projected once per base select of the `src` CTE (both
  arms alike, since it does not depend on fields or `skipped`). Rows without metadata, with a stamp outside `<S_T>`, or
  without a winning matcher read `NULL`, i.e. the `(none)` lane. There is no fallback: the matcher that won for an
  unindexed row is not recorded anywhere, and re-running today's matchers would answer a different question.
- **Unavailable.** With `read-enabled=false`, the index disabled, or a table the query reads whose `metadata` column is
  not VARIANT, the value is a `NULL` literal: every row is `(none)`, and no error is raised (so a UI toggle doesn't
  break a saved view).
- **Names.** Values stay ids (stable across renames and reorders). `GET /v1/timeline/matchers?topics=…&type=<type>`
  returns, for every matcher id found in the source topics' stamps for that type, `{id, name, ordinal, label}`: `name`
  is the matcher's current label (null when unnamed or deleted), `ordinal` its position in the newest stamp that lists
  it, and `label` is `name`, or `#<ordinal + 1>` when there is none. Names come from the current matcher table because
  they are not hashed (7.1); positions come from the registry's stored config, so a reordered or deleted matcher keeps
  the position it had when it recorded. The UI shows `label` wherever the dimension's values appear.
- **Follow.** The bus record carries the same metadata (8.6), so live events read `matched.<type>` when the record's
  stamp is known and includes the type, else `(none)`, exactly as history.

## 9. VARIANT probe and preconditions

`SchemaManager.probeVariant()` today inserts `'{"probe":true,"x":1}'::VARIANT`, which stores a `VARCHAR` scalar and
proves nothing about object shredding. The new probe, still with inlining disabled to force the Parquet path:

1. `CREATE TABLE lake.main.__variant_probe (m VARIANT)`; insert two rows with
   `from_json(?, '{"entities":{"e":"VARCHAR"},"fields":{"n":"BIGINT","s":"VARCHAR"},"stamp":"VARCHAR"}')::VARIANT`.
2. Assert `variant_typeof(m)` starts with `OBJECT` and `CAST(m.fields.n AS BIGINT)` round-trips both values.
3. Assert shredding with stats: `ducklake_file_variant_stats` (catalog metadata schema, as
   `SchemaManager` already queries `ducklake_data_file`) has rows for `"fields"."n"` with `shredded_type` `int64` and
   for `"entities"."e"` with `varchar`, with the expected min/max.
4. Clean up as today (drop, restore the inlining limit, vacuum).

Outcomes, exposed as `variantSupported` and `variantShredding` on `/health` and on `GET /topics/{t}/index`:

| Round-trip | Shredding | Result |
|---|---|---|
| ok | ok | normal |
| ok | fails | VARIANT columns as today; the index is still written (values are correct, just without stats or skipping); WARN at startup |
| fails | – | new tables get `JSON` as today; the index is disabled for them |

Independently, each writer checks its table's actual `metadata` column type from the catalog when it opens. The index
is written only into VARIANT columns; a table created as `JSON` by an earlier fallback keeps `NULL` metadata, and
readers treat it as having no compatible stamps.

## 10. Observability

All meters follow the cardinality rules: no entity ids, offsets, keys, stamps or matcher ids as tags.

| Meter | Type | Tags | Meaning |
|---|---|---|---|
| `joxette.entity.matcher.conflicts` | counter | `entity_type`, `topic` | messages where a later matcher disagreed (5.4) |
| `joxette.index.field.issues` | counter | `topic`, `field`, `reason` = `coerced` \| `invalid` \| `non_scalar` \| `too_long` \| `duplicate_key` | non-faithful field values (5.5). `field` is a config-bounded name (≤ 32 per topic) |
| `joxette.index.rows` | counter | `topic`, `outcome` = `indexed` \| `partial` (non-empty `skipped`) \| `none` (NULL metadata) | rows written |
| `joxette.index.build` | timer | `topic` | time to build metadata per batch, inside `joxette.route` |

- `joxette.route` spans get high-cardinality key values `index.stamp` and `index.members` (span-only, never meter tags).
- WARNs: conflicts (rate-limited, 5.4); the first `invalid` / `non_scalar` per (topic, field) per 10 minutes with
  partition and offset; probe outcome at startup.
- `/health` gains `index: {enabled, variantSupported, variantShredding}`.
- The UI's settings page shows the `index` section of `/config/runtime` (`RuntimeConfigResponse` gains the
  `joxette.index.*` properties).

## 11. Limits

- Fields: ≤ 16 per topic by default (`max-fields-per-topic`, at most 32); entities + fields ≤ 32 members per topic
  (`max-members`).
- Matchers: ≤ 32 per (entity type, topic).
- String values: ≤ 1024 characters, else `NULL` + skipped.
- Types: fixed per (topic, field name) and per (entity type, field name) across its topics (6.2). `HUGEINT`/`UBIGINT`
  are not offered (no stats in the experiment).
- Ids: one per (message, entity type), and one winning matcher id per (message, entity type).
- File skipping: none until DuckLake uses variant stats in planning; row-group skipping only. General tables are
  sorted by `kafka_timestamp`, so an entity id or a field value isn't clustered: row groups skip only when values are
  time-correlated (status, sport) or after compaction groups them. Entity tables are sorted by `entity_id`, so entity
  filters there skip well.
- Stats are per file and fragile: one `skipped`-free but differently typed member in a file drops the field's stats
  for it. Declared types and the type-stability rule (6.2) are what prevent that.

## 12. Migration and rollout

1. **Release A (schema, off by default).** Matcher table migration (4.3), new config tables (6.1), new probe (9),
   matcher API (4.4), index config API (6.4) and preview. `joxette.index.enabled=false`: routing changes only by
   parse-once and the single snapshot per batch; metadata stays `NULL`. The conflict check runs anyway (it needs no
   storage), so operators see conflicts before enabling the index; in the default `all` mode expensive later matchers
   (deep scans, filters, functions) are checked only on the sampled cadence (5.4), so its cost stays one lookup per
   cheap later matcher (except the re-parse fallbacks listed in 5.4: null/float/object results, invalid or
   duplicate-key values). Stamps are registered on reload even while the index is off.
2. **Release B (write).** With `joxette.index.enabled=true` writers fill `metadata`. Readers still ignore it. Verify
   on a real catalog: stats rows in `ducklake_file_variant_stats`, size and write-time overhead, `joxette.index.*`
   meters.
3. **Release C (read).** Timeline arms and follow parity, and the `matcher:<type>` dimension (8.8), behind
   `joxette.index.read-enabled`, so reads can be switched off without stopping writes. **Ships with reads off by
   default** (decided 2026-12-09): the arms are exact, but today's arm F can't be pruned and nested-column reads
   over-read, so an index read can cost more bytes than decoding (14 q10). Reads are turned on by default only if the
   follow-up (plan task C10: wall-clock cost on real data, a flat `ix_stamp` column and timeline connection settings)
   shows a win.
4. Mixed versions (rolling upgrade, catalog-mode cluster): older nodes write `NULL` metadata; readers send those rows
   to arm F. Nodes with different configs compute different stamps; both are registered, and readers handle both.

Rollback: set `joxette.index.enabled=false` (writes stop; stored metadata is harmless) or `read-enabled=false`. The
matcher table migration is not reverted; an older binary would see an `ordinal` column it ignores but would fail on
duplicate `message_type`s, so a downgrade past release A requires none to exist (documented in the release notes).

**Backfill (later, optional).** A maintenance job per (topic, `epoch_day` partition), on its own `duplicate()`
connection under the compaction lock for the target: read `(kafka_partition, kafka_offset, kafka_timestamp, kafka_key,
kafka_value, headers)` for rows with `NULL` metadata, compute metadata in Java with the current plan, load into a
temporary table, and `UPDATE … SET metadata = from_json(t.json, '<schema>')::VARIANT FROM t WHERE …` in one snapshot
per partition. DuckLake rewrites the touched files, so it is a compaction-sized cost; it would also stamp old rows with
today's entity rules, which differ from what their entity rows got, so the backfill must write `entities` only for
types whose current matchers equal the ones in force when the rows were recorded, or skip `entities` altogether.

## 13. Testing

Unit (no DuckDB):

- Matcher ordering: first non-blank id wins; a throwing matcher is skipped; reorder via `PUT` changes the winner.
- Conflict check: same id later → no conflict; different id → one counter increment per (message, type); `sampled`
  selects `offset % n == 0`; `all` evaluates cheap later matchers always and expensive ones (deep scans) only on that
  cadence; `off` never evaluates later matchers; WARN rate limit (fake clock).
- Field coercion table (5.5), parameterized (`@ParameterizedTest` with `@CsvSource`/`@MethodSource`): each type ×
  accepted / coerced / invalid input; number raw-text preservation (`1e21`, `1.50`); `non_scalar`, `too_long`,
  duplicate keys.
- Stamp: canonical JSON is order-independent for fields and types, order-dependent for matchers; matcher ids change it;
  `messageType` labels (names), mode and retention don't; `algo` does; collision detection.
- `matched`: the winning matcher's id (not its ordinal) is recorded, also after a reorder; a later conflicting matcher
  doesn't change it; a type without a winner has no member.
- Matcher dimension: `matcher:<type>` parsing and validation (type pattern, id or `(none)` values, topic sources only);
  lanes, filters (`only`, `hide`, `(none)`) and dim chips from `matched` for stamps in `<S_T>`, `(none)` for every other
  row; a `NULL` literal when reads are off; id → name / `#<position>` resolution from the registry.
- Compatibility sets (7.4) and arm SQL generation in `StreamSql` (golden SQL with bound parameters, empty `<S>` → today's
  SQL byte for byte).
- Parse-once: a topic with only header rules never parses the value.

Real DuckLake (local `DATA_PATH`, inlining disabled where files are asserted; JDBC `2.0.1.0`):

- Probe: passes on the real build; a forced failure (simulated) falls back as in section 9.
- Writer: metadata round-trips; `variant_typeof` is `OBJECT`; `ducklake_file_variant_stats` has `"entities"."<t>"`,
  `"matched"."<t>"` (`int64`) and every declared field with the declared `shredded_type` and correct min/max; a batch with a coerced value keeps
  stats (declared build); after `ducklake_merge_adjacent_files` stats survive.
- Row-group skipping: one file with 10 row groups (`parquet_row_group_size`), `EXPLAIN ANALYZE` data read for
  `CAST(metadata.fields."status" AS VARCHAR) = ?`, `CAST(metadata.fields."sportId" AS BIGINT) > ?` and
  `CAST(metadata.entities.fixture AS VARCHAR) = ?` is below 30 % of the `<>` control, as measured in the experiment.
- Pushdown through the arms: the same assertion on the timeline's generated density and values SQL (outer filter on the
  CTE column), which verifies the 8.2 assumption.
- Exactness: for a corpus of values (strings, numbers in several notations, booleans, nulls, objects, non-UTF-8, invalid
  JSON, duplicate keys, base64 headers) density, values and events results with `read-enabled=true` equal those with
  `false`, lane by lane and count by count.
- Mixed windows: half unstamped, half stamped, plus a stamp from an older field expression: results equal the
  all-decode baseline.
- Entity lanes: arm partition is exact (no message counted twice or lost) with general + entity rows; `unattributed`
  unchanged versus today.
- Matcher migration: a pre-migration database with three matchers per pair keeps routing order and ids.

End-to-end (Testcontainers Kafka + the service):

- Record a polymorphic topic with two matchers per type (ids in different fields), assert entity table rows, metadata
  ids, `matched` = the id of the matcher that matched each message, and no conflicts; then produce a message where both match different ids and assert the counter and one WARN.
- Change an indexed field's expression mid-stream; assert stamps in the registry and that the timeline returns the
  same lanes as with `read-enabled=false` across the change.
- Follow parity: a live session and a history query over the same window return the same lanes, colours, dims and
  entity attribution.
- Performance guard (not a CI gate): 10k-row batches with 3 and 10 members; record write time and file size against
  `NULL` metadata, and compare `from_json` with the typed-struct construction (5.2).

## 14. Open questions

1. Do `NULL` struct members from `from_json` become variant nulls inside the object (counted in `null_count`, small) or
   omitted keys? The experiment wrote JSON with omitted keys. Measure size with 16 declared fields mostly absent; if
   nulls cost noticeably, serialise only present members and keep `from_json` for typing (it accepts missing keys).
2. Does `TIMESTAMPTZ` shred with stats in VARIANT on this build? If yes, switch `timestamp` fields to it before
   release B (type stability makes a later switch a rename).
3. Should `double` and `timestamp` fields get a typed timeline dimension (numeric ranges, sorted lanes)? That needs new
   syntax, so it is out of scope here.
4. When DuckLake starts using `ducklake_file_variant_stats` for file pruning, is a general-table sort that clusters a
   chosen indexed field (per topic) worth offering? It would trade time locality for value locality.
5. Should the conflict-check mode be per topic? v1 keeps it global.
6. Retention of `metadata_index_stamps`: rows are tiny and stamps change only on config edits, so v1 never prunes. A
   later job could drop stamps no row references once retention has deleted their data.
7. Matcher names are resolved from the current matcher table, so a deleted matcher loses its name (it shows as
   `#<position>`). Should the registry also keep the last known name per matcher id (unhashed, updated on rename)?
8. A matcher's position can differ between stamps (after a reorder); `/timeline/matchers` reports the newest. Is a
   per-stamp position ever worth showing?
9. Should the API gain a `name` alias for `messageType` (4.6)? Only if cheap, in the UI/API task that redesigns the
   matcher editor; the stream timeline's UI wiring of `matcher:<type>` (suggestions, chips, showing `label`) belongs to
   that UI work too.
10. **Read cost of the arms (C8 measurement and the arm F investigation, 2026-12-09; DuckDB 2.0.1 + DuckLake).**
    Exactness holds; cost doesn't, which is why release C ships `read-enabled=false` (12).
    - *Nested-column over-read:* with Parquet prefetching on, reading any nested column (the VARIANT `metadata`, and
      `headers` LIST) costs about 1 MB per column chunk per row group (or up to EOF), whatever its real size:
      `count(metadata)` read 62.5 MB of a 66 MB lake whose metadata chunks total about 1 MB (0.85 MB with
      `disable_parquet_prefetching`). Arm I pays it too, and so do events through `headers`. Gap, request-sizing,
      cache and thread settings don't change it (a DuckDB issue to file).
    - *Arm F can't be pruned:* no VARIANT predicate prunes NULL or not-indexed rows (`metadata IS NULL`,
      `metadata.stamp IS NULL`, `skipped IS NOT NULL`, `NOT COALESCE(…)`, `variant_typeof`, OR forms all read every row
      group). Only a value comparison on a member present in the file prunes, per row group:
      `CAST(metadata.stamp AS VARCHAR) NOT IN (S)` (not the un-CAST form). Files written before the members existed
      are never pruned. DuckLake doesn't use `ducklake_file_variant_stats` to skip files (all files in the window are
      opened for every VARIANT predicate), so 8.2's claim about pre-feature windows was wrong (corrected there).
    - *Today's arms:* 107–287 % of the all-decode bytes locally (C8's test: `only` 61–63 % of the `hide` control, about
      3× all-decode; density with an entity filter 6 %), and exactly 100 % on S3 with small files (the external file
      cache fetches files up to about 2 MB whole). Splitting arm F by predicate is worse (190–550 %).
    - *Flat `ix_stamp VARCHAR` column (option measured):* written at ingest (= stamp when metadata is non-NULL and
      nothing skipped, else NULL; every scrub sets it NULL too), arms `ix_stamp IN (S)` / `ix_stamp NOT IN (S) OR
      ix_stamp IS NULL`. Pruned by Parquet stats and DuckLake file stats (`ix_stamp IS NULL` over a stamped window opens
      0 files); identical results in all 144 measured groups. Locally 21 % of all-decode for an `only` filter (4 % with
      `disable_parquet_prefetching` on the timeline connections); on S3 it needs
      `external_file_cache_remote_max_block_size=262144` on the timeline connections (5–20 % for `only` filters on
      small files), large row groups 42–50 %.
    - *Not yet measured:* wall-clock query time (bytes and request counts only). Plan task C10 measures it on real data
      and adds the flat column and connection settings only if it pays.
11. **Known items left for later (final review, 2026-12-09).**
    - *Retention waits without a bound on a started drain task* (`RetentionService`, drain fallback): once the task has
      started, `task.result().get()` has no bound, so a drain wedged in native I/O keeps retention (and its compaction
      locks) waiting; the maintenance connection's 30 s `http_timeout` bounds each request but not a multi-request
      statement. Fix: wait with a long bound (e.g. 10 min), then take the `releaseLater` path.
    - *Snapshot export is not a consistent cut* (`exportLakeTables` COPYs each lake table in its own autocommit): an
      export racing an erasure can capture a general table before its scrub and the entity table after the delete.
      Fix: export every table `AT (VERSION => <one snapshot id>)`.
    - *GDPR erasure leaves the erased id in other entity tables' metadata*: entity rows of other types for the same
      message keep `metadata.entities.<erased type> = <id>` (the C4 entity-row scrubs were reverted). No read uses them
      today; entity-source cross-type filters (deferred) must scrub these on erasure or ignore the erased type's ids.
    - *Scrub gate*: maintenance scrubs consider only topics with a written stamp (`metadata_index_stamps.written_from`,
      set once by a router reload while `joxette.index.enabled`; reloads register stamps whatever the switch says, so
      presence alone would gate nothing). Readers still key on stamp presence.
    - *Erasure is not bucket-pruned*: a GDPR delete must remove every row of the id, including rows written under an
      earlier bucket count, so its entity-table statements (the delete and the positions to scrub) filter on
      `entity_id` only and don't rely on the bucket invariant replay uses (`CassetteLifecycleServiceScrubTest`
      `rowsWrittenUnderAnEarlierBucketCount_areErasedAndScrubbed`). The cost: they read every file of the entity table.
      A pruned first pass would need an unpruned check for the remainder in the same transaction, so it isn't done.
