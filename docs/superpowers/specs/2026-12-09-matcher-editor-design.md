# Matcher editor with a live preview, and the "re-route a window" job: design

Date: 2026-12-09. Status: design; P1, P2 and P4 built, P3 blocked. Revised 2026-12-10 after review
(`.superpowers/sdd/matcher-editor-spec-review.md`): preview sampling, the re-route job's pauses, lock lifetime,
`known_entities` deltas, deletion ledger completeness, versions and many clarifications.

Inputs:

- The approved canvas `Joxette matcher editor` (three boards): *Entity matchers · hits & misses* (`Main.dc.html`),
  *Grouped by entity · save summary* (`ByEntity.dc.html`), *Message tagging rules · re-route job* (`Tagging.dc.html`),
  and its flow note: pick a field in a message or accept a suggestion, the rule joins the ordered list, the preview
  re-evaluates the draft on the server (latest 500, or the timeline window), Save applies going forward, and
  "Re-route a window…" backfills a chosen range as a background job.
- `docs/superpowers/specs/2026-12-07-metadata-index-design.md` (the index spec, as built and amended; cited below as
  "index spec §n") and `docs/metadata-index.md`.
- Code as of `360c159`: `ui/src/routes/entities/$entityType/index.tsx` (`SourceCard`, the A17 ordered list with ↑/↓
  reorder through `PUT …/matchers`), `ui/src/lib/matchers.ts`, `ui/src/api/client.ts`, `ui/src/routes/topics/$topic.tsx`
  (tagging rules in the Settings view), `ui/src/routes/brokers/$brokerId_.topics.$topic_.playground.tsx`,
  `ui/src/components/stream/*` (stream timeline), `IndexPreviewService`, `FieldSuggestionsService`,
  `ConfigRepository` (matchers, tagging rules), `MessageRouter`, `EntityIndexScrubService`, `CompactionLockManager`,
  `DuckLakeWriteChannel`, `docs/openapi.json`.

Decisions taken in the brainstorm, binding here:

1. The preview shows both views, *hits & misses* (per message: which matcher matched or missed, per message type) and
   *by entity* (one lane per extracted id), plus coverage numbers.
2. Entity matchers (per entity type × topic) and message-type tagging rules (per topic) get separate editors that share
   the editing and preview components. Indexed fields get a third editor built from the same parts.
3. Rules are authored three ways: clicking a field in a sample message, accepting a server suggestion, or typing the
   source and expression.
4. Preview data is either "Latest 500" or "Timeline window" (a time range, sampled evenly), evaluated on the server by
   `POST /v1/topics/{topic}/index/preview`.
5. Save applies forward only. Stored data keeps its ids. "Save, then re-route a window…" starts an optional background
   backfill job.
6. A matcher's optional Name identifies the message shape it handles. The API field stays `messageType`. Unnamed
   matchers show as `#<position>`.
7. Data correctness first: index equals decode, and the erasure and scrub invariants of the index spec (§8.3,
   `docs/metadata-index.md` "Erasure and entity retention clear the index") hold through every new write path.

### Background: coordination state is process-local today

Two facts of the current build shape the phasing (re-review R1, R2):

- **Config and coordination tables are per process in multi-node deployments.** `DuckDBConfig` opens the plain tables
  (topic and entity config, matchers, `known_entities`, `compaction_locks`, `joxette_instances`, `export_jobs`, …) in
  the main DuckDB database. With the embedded catalog that is the single process's database file; with Quack or
  PostgreSQL it is `./data/joxette.db`, which its class doc calls "local to each Joxette process and … never stored in
  the remote DuckLake catalog". Every statement uses unqualified names. Only the `lake.*` tables are shared.
- **`ConfigEventBus` is process-local in `catalog` mode** (each process self-joins a one-member Pekko cluster); peers see
  config changes through `RecordingConfigWatcher`'s 30 s reconcile poll (`RECONCILE_INTERVAL_SECONDS`).
- `docs/clustering-deployment.md` says the opposite ("Cross-process coordination runs through the shared catalog, not
  Pekko"). That contradiction predates this spec and is left for the follow-up spec **"shared coordination state for
  clusters"**, which will decide where cross-node state lives; this spec doesn't edit that doc.

Consequently P1 and P2 rely only on what works today, and everything that needs cluster-wide state (P3, node rule
reports, pause leases, `complete_from`, the cluster-wide tagging capability gate) is **blocked** on that follow-up spec
(§19). Their design stays here so the follow-up has concrete requirements.

## 1. Goal

Give operators one place per rule set to build and change the rules that decide what Joxette stores about a message,
and to see what a change would do before saving it:

- **Entity matchers** of one (entity type, topic) pair: ordered; the first matcher that extracts a non-blank id decides
  the message's id for that type.
- **Message tagging rules** of one topic: ordered; the first rule that extracts a value sets the general row's
  `message_type`.
- **Indexed fields** of one topic: typed values copied into `metadata.fields` (index spec §5.5).

Each editor holds a client-side draft, previews it on real recorded messages through the server's preview endpoint,
and saves it as a whole ordered list. A separate background job, **re-route a window**, rewrites stored rows of a time
range so they match the saved rules.

## 2. Non-goals

- No change to entity routing semantics, the stamp (index spec §7) or what ingest writes for a given rule set. Saving
  behaves as today's `PUT …/matchers` / `PUT …/index/fields` (plus `If-Match`). Two additions touch ingest: P2's new
  tagging label sources (`labelFrom: value | firstKey`, §9.1) and P3's recorder pause gate (§11.5).
- The editor preview never reads the metadata index. Index reads ship off (`joxette.index.read-enabled=false`), and the
  preview must be correct whatever the index switches say (§7.8).
- No new timeline syntax. The `matcher:<type>` dimension already exists on the server; its UI wiring is phase P4 (§12).
- No `name` alias for `messageType` in the API (index spec §14 q9): the UI maps "Name" to `messageType` in one place
  (`ui/src/lib/matchers.ts`) and the API stays as released.
- No full-topic backfill, no automatic re-route on save, and no change to GDPR erasure or truncate semantics beyond
  recording them in the deletion ledger (§11.7, §11.8).

## 3. Information architecture

### 3.1 Where the editors live

| Editor | Entry points | Route (TanStack file) |
|---|---|---|
| Entity matchers for (type, topic) | Entity type page, Sources card of each topic: "Edit matchers"; topic page Settings view, new "Entity sources" section: one link per type the topic feeds | `/topics/$topic/matchers/$entityType` (`ui/src/routes/topics/$topic_.matchers.$entityType.tsx`) |
| Message tagging rules (topic) | Topic page Settings view, "Message tagging rules" section: "Edit tagging rules" | `/topics/$topic/tagging` (`$topic_.tagging.tsx`) |
| Indexed fields (topic) | Topic page Settings view, new "Indexed fields" section: "Edit indexed fields" | `/topics/$topic/index-fields` (`$topic_.index-fields.tsx`) |

The entity matcher editor lives under `/topics/…` although the canvas breadcrumb reads *Entities / fixture / Sources*:
a path under `/entities/$entityType/…` would compete with the existing `/entities/$entityType/$entityId_/timeline`
route (an entity id `sources` with a topic `timeline` would be shadowed). The breadcrumb stays entity-first as drawn
(`Entities / <type> / Sources / <topic>`), with the topic name linking to the topic page.

The existing in-place editing moves into the editors:

- `SourceCard` (entity type page) keeps a read-only matcher table (position, Name, source, expression) and gains
  "Edit matchers". Its ↑/↓, Delete and "+ Add Matcher" controls are removed in P1; `AddSourceModal` keeps its initial
  matcher list (creating a source), then offers "Open matcher editor" in its success toast.
- The topic page's tagging table (`AddMatcherModal`, delete by label) becomes a read-only summary with "Edit tagging
  rules" in P2, plus the one-line preview summary from the canvas ("Preview (latest 500): 3 types found · 0 messages
  without a type · open preview"), computed from the editor's last cached preview when present, else omitted.

### 3.2 URL state

The page is deep-linkable for everything except the draft itself:

| Search param | Values | Meaning |
|---|---|---|
| `view` | `hits` (default) \| `entity` | Hits & misses or By entity. Tagging and indexed-field editors have only `hits`. |
| `data` | `latest` (default) \| `window` \| `message` | Preview data mode (§7.1). `message` is only set when a message was handed over (§3.3). |
| `from`, `to` | ISO instants | The window for `data=window`, written by the shared `TimeWindowUrlSync`/`TimeWindowBar`, same names as the timeline. This is the app-wide window (`timeWindowStore`) on purpose: opening the topic timeline from the editor shows the same range. |
| `sel` | `<partition>:<offset>@<epochMs>` | The selected message in the preview. |
| `show` | `all` (default) \| `misses` \| `conflicts` \| `changed` | Filter of the messages table. |

The draft is not in the URL (expressions can be long, and a shared link must not carry unsaved rules). It is kept in
`sessionStorage` under `joxette:rule-draft:<kind>:<topic>[:<type>]` together with the `version` it was based on
(§5.6), so a reload keeps it; a draft whose base version is no longer current reopens with the conflict banner of §5.6.

### 3.3 The old playground

`/brokers/$brokerId/topics/$topic/playground` (single expression against one peeked message, then "Save as topic
matcher" / "Save as entity matcher") is retired in P2:

- On the broker topic page, "Test this message in playground" becomes "Build a rule from this message…" with a menu:
  "Message tagging rules" and one "Entity matchers · <type>" per type the topic feeds. It navigates to the editor with
  the peeked message in router state (`key`, `value`, `valueEncoding`, `headers`, as the playground receives it today)
  and `data=message`: the preview evaluates the draft on that message (supplied-message mode) and the message viewer
  shows it for picking. The preview's `messages[].value` is a string: a peeked value with `valueEncoding: 'utf8'` is
  sent as is; a `base64` value is decoded and sent when the bytes are valid UTF-8, else it is omitted and the editor
  offers only key and header rules for that message ("binary value: value rules can't be tested on it"). The broker id is
  dropped: topics are keyed by name.
- For a broker topic that Joxette does not record, the item reads "Record this topic to build rules" and opens
  `AddTopicModal`: the preview endpoint and the rule APIs need a registered topic.
- The old route stays one release as a redirect to `/topics/$topic/tagging` (router state is passed through when
  present). `POST /v1/matchers/preview` stays (index spec §6.4); the UI no longer calls it.

## 4. Page layout (all three editors)

As drawn on the canvas, two columns:

- **Left:** the ordered rule list (§5.3) with the add row at the bottom, then the *Suggested* panel (§6.2).
- **Right:** the preview (§7): header with the view toggle (Hits & misses / By entity) and the data toggle (Latest 500 /
  Timeline window), the legend and sample line ("500 latest messages · 10:01–10:58 today", "Window Dec 7 09:00 – Dec 8
  09:00 · sampled 2,000 of 71,782 messages, evenly spread"), the lanes, the coverage table, and below it the
  *Selected message* panel (§6.1).
- **Page header:** breadcrumb, title, the explanation line ("matchers run in order; the first one that extracts an id
  decides the message's **fixture** id"), and the actions "Re-route a window…" (P3) and "Save N matchers" (disabled
  while the draft equals the stored list).

Below 1100 px the columns stack (list, then preview). Container queries, not viewport breakpoints, decide this
(`prefer-container-queries`), because the editor can also be opened in a narrow side panel later.

## 5. Shared editing model

### 5.1 Rule kinds

One generic list editor, parameterised by a `RuleKind` adapter in `ui/src/lib/ruleKinds.ts`:

| | Entity matcher | Tagging rule | Indexed field |
|---|---|---|---|
| Stored as | `entity_source_matchers` | `topic_message_type_matchers` (P2 model, §9.1) | `topic_indexed_fields` |
| Identity | `id` (integer) | `id` (integer, P2) | `name` |
| Order | `ordinal`, evaluation order | `ordinal`, evaluation order (P2) | `ordinal`, display order only |
| Name | optional (`messageType`), shown as `#<position>` when absent | label: literal (required), "from the extracted value" or "first object key" (§9.1) | required, `[a-z][a-zA-Z0-9_]{0,62}`, unique case-insensitively |
| Source | `key` \| `value` \| `header` | same | same |
| Expression | Jayway JSONPath for `value`; header name for `header`; none for `key` | same as entity matcher | `FieldPath` subset `$.a.b[0]`, ≤ 6 steps, for `value`; `[A-Za-z0-9._-]{1,128}` for `header`; none for `key` |
| Type | – | – | `string` \| `long` \| `double` \| `boolean` \| `timestamp`, fixed once saved |
| Cap | 32 per pair | 32 per topic (P2) | `joxette.index.max-fields-per-topic` (16) and `max-members` (32) |
| Save | `PUT /v1/entities/{type}/sources/{topic}/matchers` | `PUT /v1/topics/{topic}/matchers` (P2) | `PUT /v1/topics/{topic}/index/fields` |
| Preview candidate | `entities: {<type>: [...]}` | `messageTypes: [...]` (P2 extension) | `fields: [...]` |

### 5.2 Draft state

`useRuleDraft(kind, scope)` holds:

```ts
interface DraftRule {
  key: string            // client-only stable key (crypto.randomUUID()), survives reorders and edits
  id?: number            // stored id; absent for a rule added in this draft (indexed fields: the stored name)
  name: string | null    // entity matcher Name / tagging label / field name
  labelFrom?: 'literal' | 'value' | 'firstKey'   // tagging rules only (§9.1)
  source: 'key' | 'value' | 'header'
  expression: string | null
  type?: 'string' | 'long' | 'double' | 'boolean' | 'timestamp'     // indexed fields only
  origin: 'stored' | 'added'
}
interface Draft { baseVersion: string; base: DraftRule[]; rules: DraftRule[] }
```

- **Operations:** add (append, or insert at a position), edit in place, delete, move (to an index). Every operation is
  a pure reducer in `ui/src/lib/ruleDraft.ts`, unit-tested without React.
- **Dirty:** the draft differs from `base` in order, membership or any field. A rule edited back to its stored values
  is not dirty. The header shows "N unsaved changes" and per-row markers (added / edited / moved); deleted rules are
  listed under the list as "Removed: #2 resultSet" with Undo until saved.
- **Discard** restores `base` (confirm when dirty). Leaving the page with a dirty draft asks first (TanStack Router
  `useBlocker` plus `beforeunload`).
- **Identity preservation:** editing a stored rule keeps its `id`. Deleting a stored rule and re-adding the same
  expression produces a rule without an id, so a new matcher id (and a new stamp, index spec §7.1). The editor says so
  next to the Undo ("re-adding creates a new matcher id; use Undo to keep the old one").

### 5.3 The list

- Each row as drawn: drag handle, 1-based position, source chip and expression (monospace), a stat line from the last
  preview (`Name · 412 of 500 messages`, or for an unnamed matcher `#3 · 4 of 500 messages`), a conflict badge
  (`2 conflicts`) when this rule is the later, disagreeing matcher of any conflict (§7.5), Edit (pencil) and Delete (×).
- **Reorder by drag** with `@atlaskit/pragmatic-drag-and-drop` (`draggable` and `dropTargetForElements` from the
  element adapter, `attachClosestEdge` / `extractClosestEdge` from the hitbox package), the same pattern as
  `StreamLanes` (`dropBefore`). Never `@dnd-kit`.
- **Reorder by keyboard:** Alt+↑ / Alt+↓ on a focused row (`aria-keyshortcuts="Alt+ArrowUp Alt+ArrowDown"`), plus
  "Move up" / "Move down" in the row's overflow menu for pointer users who don't drag. Focus stays on the moved row; a
  polite live region announces "Matcher 3 moved to position 1".
- **Edit** opens the row inline: Name, Source, Expression (the input of §6.3), and for indexed fields Type. Enter
  applies to the draft, Escape cancels. Nothing is sent to the server except the preview.
- **Add row** at the bottom: Source, Expression, Add (and Name/Type where required). Picking a field (§6.1) or
  accepting a suggestion (§6.2) fills it and appends at once; the new row is focused and scrolled into view.

### 5.4 Validation

Three layers, cheapest first; none blocks typing:

1. **Client, immediate:** source enum; expression required for `value`/`header`; header name pattern; `FieldPath`
   syntax and depth ≤ 6 for indexed fields (same regex as the timeline's `JSON_PATH`, built from `StreamLimits.SEGMENT`,
   plus the depth check); field name pattern and case-insensitive uniqueness; caps; exact duplicates are marked on the
   second row ("never reached: same as #1"): for entity matchers the same source and expression, for tagging rules the
   same source, expression and `labelFrom` (whatever the labels), for indexed fields the same source and expression
   under two names (pointless: a warning in the editor; the server's field validation decides whether it is accepted).
   The first two are a `400` on the server, because the second rule can never win.
2. **Server, through the preview:** the preview validates the candidate like the write (index spec §6.4,
   `docs/metadata-index.md` "Preview"): a `400 ERR_VALIDATION` marks the draft invalid; the last valid preview stays on
   screen, dimmed, labelled "Preview of an earlier draft". P1 makes the error `field` precise (additive, the `message`
   text is unchanged): `entities.<type>[<i>].idExpression`, `fields[<i>].expression`, `messageTypes[<i>]…` (`i` = list
   index), so the UI puts the message on the right row; an error naming no index is shown above the list.
3. **Preview warnings** (`warnings[]`, non-fatal): a field whose type would change on the topic, in its stamp history or
   against a sibling topic (what `PUT …/index/fields` would refuse with `409`) is marked on the row with the reason and
   disables Save until fixed; the `entities` warning (the topic's mode writes no entity rows) becomes the banner of §14.

### 5.5 What Save sends

Save always sends the full ordered list, which is also the reorder operation:

- Entity matchers: `PUT /v1/entities/{type}/sources/{topic}/matchers` with
  `[{id?, messageType?, idSource, idExpression}]` in draft order; rules with `origin: 'stored'` carry their `id`, new
  ones none. `messageType` is omitted when the Name is empty. `[]` removes every matcher (the mapping stays; the
  editor asks for confirmation: "the topic will stop producing <type> ids").
- Tagging rules: `PUT /v1/topics/{topic}/matchers` (P2, §9.1).
- Indexed fields: `PUT /v1/topics/{topic}/index/fields` with `[{name, source, expression, type}]`.

The response is the stored list; it replaces `base` and the draft (new ids appear), the `sessionStorage` draft is
removed, and the queries `['entities', type, 'sources']`, `['topics', topic, 'index']` and the editor's own list
query are invalidated. A `503 ERR_UPSTREAM_UNAVAILABLE` from the fields `PUT` **with** `reason: "stamp-not-registered"`
(an extension P1 adds to exactly that case) means the list was stored but the topic's stamp couldn't be registered
(`docs/metadata-index.md`): the editor treats it as saved, reloads, and shows "Saved; this node records the topic without
metadata until its next reload". Any other `503` (`GlobalExceptionHandler` maps every `SQLException` to it, so it may
mean nothing was stored) keeps the draft and says "Not saved: the service is unavailable", with Retry.

### 5.6 Concurrency: list versions and `If-Match`

`PUT` replaces the whole list, so two people editing at once would silently overwrite each other. P1 adds an
optimistic version to every rule list:

- `version` = the first 16 lower-case hex characters of SHA-256 over the UTF-8 **canonical JSON** of the stored list.
  Unlike the stamp it covers names, because a rename is a change someone else would lose. Canonical JSON: an array in
  evaluation (or display) order, one object per rule; every key always present, `null` for an absent value, keys in
  lexicographic order, no insignificant whitespace, strings escaped as Jackson's default writer does, integers without
  sign or leading zeros; ordinals are not included (the array position is the order). Keys per kind: entity matcher
  `{id, idExpression, idSource, messageType}`; tagging rule `{id, idExpression, idSource, labelFrom, messageType}`;
  indexed field `{expression, name, source, type}`. The format is fixed; a change would need a new prefix, so the version
  is comparable across nodes and releases. Golden vectors in Java tests pin it (the UI never computes it).
- **Read:** new `GET /v1/entities/{type}/sources/{topic}/matchers` returns `{version, matchers}` and `ETag:
  "<version>"`; `GET /v1/entities/{type}/sources` adds `matchersVersion` per source; `GET /v1/topics/{topic}/index` adds
  `fieldsVersion` in the body only (an `ETag` there would describe the whole plan, not the field list). P2 adds
  `version` and `ETag` to `GET /v1/topics/{topic}/matchers` (tagging rules).
- **Write:** the three `PUT`s accept `If-Match: "<version>"`. A mismatch is `412` with a new error code
  `ERR_PRECONDITION_FAILED` (a `JoxetteException` subclass, added to `docs/error-handling.md`) and the extension
  `currentVersion`. Without `If-Match` the `PUT` is unconditional, as today (scripts keep working). A conditional `PUT`
  that loses to a concurrent writer of the same config database (DuckDB's write-write conflict, or a constraint
  violation such as two writers both starting from an empty list) is also a `412`, with `reason: "concurrent-write"`
  and no `currentVersion` (the winner may not have committed yet); the client reloads. `PUT` responses keep their array
  body (backward-compatible) and carry the new version as `ETag` only; `POST` and `PATCH` responses carry it in the body
  (`listVersion`) and as `ETag`; `DELETE` keeps answering `204` without a body and carries it as `ETag` only. Every
  version a response names is computed in the same critical section as the write (amended 2026-12-10).
- **Atomicity:** each `PUT` reads the stored list, computes its version, compares it with `If-Match` and replaces the
  list in **one** DuckDB transaction on the config connection (`ConfigTransactions.run`), so the check holds against
  every writer of that config database. Today that database is per process in multi-node deployments (Background), so
  the guarantee is per node there; it becomes cluster-wide when the config tables are shared (§19).
- **CORS:** `WebConfig` adds `PATCH` to `allowedMethods` (the matcher and field `PATCH` endpoints exist but a cross-origin
  UI can't call them today) and `exposedHeaders("ETag")`: the UI reads a `PUT`'s new version from the `ETag` header.
- **UI on 412:** a dialog "These matchers were changed after you opened them" with a side-by-side diff of their list
  and your draft, and three actions: *Load theirs* (discard the draft), *Keep mine* (re-send with the new version;
  draft rules whose `id` no longer exists are sent without one and listed: "#2 was deleted by someone else and will be
  re-created with a new id"), *Review* (close; the draft stays, rebased on their list, with the conflict banner).
- A draft restored from `sessionStorage` whose `baseVersion` differs from the server's shows the same choice on open.

### 5.7 Permissions

`POST`/`PUT`/`PATCH`/`DELETE` need `X-API-Key` when `joxette.security.api-key` is set (`SecurityConfig`); that includes
`POST …/index/preview` and the re-route job. The UI does not hold an API key today (a deployment that sets one fronts the
UI with a proxy that adds it). The editor therefore treats `401 ERR_UNAUTHORIZED` (or `403`) from a save or a preview as
a mode, not an error toast: "Changes need an API key on this deployment". The stored list is still shown (GETs are open)
and the editor locks: the list can't be changed (no add, edit, delete, reorder or pick), Save and the preview are
disabled with that explanation, and the preview panel says it needs the key. Discard stays enabled, so a draft restored
from the session can be thrown away. The preview keeps requiring the key (settled, §18): it writes nothing, but it
costs up to 10 s on the shared timeline pool and returns per-message results. This is not a permission level: Joxette
has one optional shared API key and no users or roles (settled, §18).

## 6. Authoring

### 6.1 Pick a field in a message

The *Selected message* panel shows the selected preview message (a row of the messages table or a tick in either
view): partition, offset, time, the message type, the draft's result for it (id per type, deciding matcher, conflicts,
stored id), then the key, headers and value.

- **Data:** sampled messages are fetched on selection with `GET /v1/timeline/record` (`topics=<topic>`, `topic`,
  `partition`, `offset`, `at` = the preview's `timestamp`; the timeline's dedicated record pool), exactly as the timeline
  side panel does (`streamTimelineApi.record`, aborted when the selection changes). For `entity_only` topics the source
  is `entityType=<storedIn>` (§7.2). Supplied messages (§7.1) are already in the client.
- **Value:** rendered with the timeline's `jsonLines` (`ui/src/components/stream/streamJsonLines.ts`), the same line
  model `StreamJson` uses, with a different action: every scalar line becomes a button "Use as matcher: `$.coverage.fixtureId`"
  (shown on hover and on focus, as drawn). The expression comes from the line's `path`:
  - for entity matchers and tagging rules (Jayway), `$.a.b[0]` when every key matches `StreamLimits.SEGMENT`
    (`[A-Za-z_][A-Za-z0-9_-]{0,63}`), else bracket notation for the offending keys (`$['order id'].x`), escaped;
  - for indexed fields, only `line.jsonPath` (the timeline allowlist, which is also `FieldPath`'s) and depth ≤ 6; other
    scalars are not offered, with a tooltip "outside the indexed-field path subset".
  - Arrays are folded as in the timeline (`ARRAY_LIMIT`); an element offers `…[i]` as is (the user can edit it to
    `[0]`).
- **Headers:** one row per header (`StreamHeaders` layout); each offers "Use header `x-fixture-id`" (source `header`,
  expression = the key). Keys outside `[A-Za-z0-9._-]{1,128}` are not offered for indexed fields.
- **Key:** "Use the key" (source `key`).
- **Values that are not JSON** (plain text or binary, base64 in the record) show as text: only key and header picks are
  offered, with the note "value-source rules need a JSON value".
- For indexed fields the pick also proposes a type from the picked value: integer token → `long`, other number →
  `double`, `true`/`false` → `boolean`, ISO-8601 with offset → `timestamp`, else `string`; and a name from the last path
  segment (lower-camel, pattern-checked, made unique with a numeric suffix).

### 6.2 Suggestions

The *Suggested* panel lists fields "present in most messages of a type, with id-like values, that no matcher covers
yet", each with Accept / Edit / Dismiss as drawn. They come from the preview response (`suggest`, §7.2), because only
the server has every sampled value parsed:

- **Input:** the messages of the sample without a draft id for the editor's entity type ("uncovered"), grouped by their
  stored `message_type` (no type → group "(no type)").
- **Candidates:** per group, scalar leaves of the parsed value at depth ≤ 6 whose keys match `StreamLimits.SEGMENT`
  (arrays by their first element, as `/timeline/fields` does), every header key matching `[A-Za-z0-9._-]{1,128}`, and
  the key.
- **Kept when:** present (non-null, non-blank) in ≥ 90 % of the group; every value a JSON string or integer of 1–128
  characters (booleans, floats, objects excluded); at least 2 distinct values in groups of ≥ 5 messages; values are
  not all ISO-8601 timestamps; and the (source, expression) is not already in the draft.
- **Ranked by** (1) agreement with the draft on covered messages: among covered messages where the candidate is present,
  the share where its value equals the draft id ("agrees with matcher 1" at ≥ 95 %); (2) a name hint: the last segment
  is `id`, ends in `Id`/`_id`, or contains the entity type name, case-insensitively; (3) presence.
- **Output:** at most 3 per group and 10 in total:
  `{source, expression, group, groupSize, present, distinct, agreesWith?: {ordinal, agreeing, compared}, nameHint}`,
  rendered as in the canvas: "value · in 23 of 23 coverage messages · 9 distinct ids", "header · in 98 % of messages ·
  agrees with matcher 1".
- **Dismiss** hides a suggestion for this browser (`localStorage`, per topic and type); Edit puts it in the add row.
- Tagging rules get suggestions for *discriminators* instead (P2, `suggest: {kind: "messageType"}`): candidates (same
  extraction as above, plus a `firstKey` candidate) present in ≥ 90 % of all sampled messages with 2–50 distinct values.
  When the sample has at least two stored types, a candidate is kept if its **purity** is ≥ 0.95 (the share of messages
  whose candidate value maps, by majority, to their own stored type) and ranked by purity, then presence. When there are
  fewer than two stored types (a topic without tagging rules: everything is "(no type)"), it is kept if its normalised
  entropy (Shannon entropy of its value distribution divided by log2 of its distinct count) is ≥ 0.5, so one dominant
  value doesn't win, and ranked by fewest distinct values, then entropy. At most 5.
  Indexed fields get none from this panel; their author path is the message viewer and autocomplete.

### 6.3 Typing an expression

The expression input is a `StreamCombobox` (ARIA combobox, as in the timeline pickers):

- **Autocomplete** for `source: value` from the field suggestions endpoint `GET /v1/cassettes/topics/{topic}/fields`
  (`cassettesApi.getTopicFields`; for `entity_only` topics `GET /v1/cassettes/entities/{type}/fields`). Its contract:
  value paths come back as `$.value.<path>` and envelope paths (`$.key`, `$.headers`, `$.topic`, `$.partition`,
  `$.offset`, `$.timestamp`) are mixed in. The editor strips the `$.value.` prefix (`$.value.a.b` → `$.a.b`), drops the
  envelope paths (the key is offered as `source: key` instead), and keeps only paths matching the timeline's
  `JSON_PATH`. The service walks at most `MAX_DEPTH` = 4 levels including `value`, so deeper paths are typed or picked
  (§6.1). Indexed fields additionally drop paths deeper than 6 steps. The entity variant samples the whole entity table,
  so its paths come from every topic feeding the type, not only this one; the list says so.
- **Header names** for `source: header` from `GET /v1/timeline/header-keys` (as the timeline's header picker; top 20,
  typed text as `q` after 200 ms).
- **Free text** is accepted and validated as in §5.4. Jayway syntax beyond simple paths (filters, `..`, wildcards) is
  allowed for entity matchers and tagging rules (the router accepts it; the conflict check runs such matchers on the
  sampled cadence at ingest, index spec §5.4, and the row shows "checked for conflicts on 1 in
  `conflict-sample-every` messages at ingest"); for indexed fields it is a `400` and marked as such immediately.

## 7. Preview

### 7.1 Data modes and request shapes

All modes call `POST /v1/topics/{topic}/index/preview`. The candidate part is the draft for the editor's own rule set
only; everything else defaults to the stored config on the server:

- entity matcher editor: `entities: {<type>: draft}`;
- tagging editor: `messageTypes: draft` (P2);
- indexed-field editor: `fields: draft`.

| Mode | Request | Notes |
|---|---|---|
| Latest 500 | `sample: 500`, `spread: "newest"`, no `from`/`to` | The newest 500 recorded messages of the topic (a new request form, §7.2: no window, so no range lookup is needed, also for `entity_only` topics). Nothing recorded: empty state. |
| Timeline window | `from`, `to` from the page's window bar, `sample: 2000`, `spread: "even"` | Evenly spread over the window (§7.2). Default window: the app's current time window when one is set (a fixed window, or a live span the user chose), else the last 24 h clipped to the recorded range (`/timeline/range`). |
| This message | `messages: [{key, value, headers}]` | Handed over from the broker page (§3.3); partition 0, offset 0, current time (server rule). |

Every request carries `compare: true` and, in the entity editor, `suggest: {type: <type>}` (the first one of a mode
too). Every request of a mode after the first sends `sampleId` instead of `from`/`to`/`sample` (§7.3).

### 7.2 Preview endpoint extensions (P1 unless marked)

All additive; an older server ignores the new request members and omits the new response members, and the UI then
hides what depends on them (`windowTotal`, compare, suggestions).

| Member | Request / response | Behaviour |
|---|---|---|
| Window optional for `newest` | request | `sample` + `spread: "newest"` without `from`/`to` samples the newest messages of the whole topic (top-N by `kafka_timestamp DESC`). `from`/`to` remain required for `even`. |
| One row per position | both spreads (P1) | The sample keeps one row per `(topic, kafka_partition, kafka_offset)`, the newest recorded copy, so redelivered copies don't count twice; the cost stays that of today's top-N or of the `even` pass, never a window function over the whole window. **`newest`:** a narrow top-N query reads the newest `sample × 1.1` rows (`kafka_partition`, `kafka_offset`, `kafka_timestamp`, `recorded_at`, value length) by `kafka_timestamp DESC`; Java keeps the newest-recorded copy per position; if fewer than `sample` positions remain, it reads the next `sample × 1.1` rows below the oldest one read, up to 3 top-ups (then the sample is just smaller); a second query fetches the payloads of the kept copies by `(kafka_partition, kafka_offset, recorded_at)`. **`even`:** see below. **Entity-table sampling** (`entity_only`, below) takes distinct positions the same way. |
| `spread` | request: `newest` (default, today) \| `even` | `even`: a first query reads only `(kafka_partition, kafka_offset, kafka_timestamp, recorded_at, octet_length(kafka_value))` of the window in `(kafka_timestamp, kafka_partition, kafka_offset, recorded_at DESC)` order, counts it (`windowTotal`) and keeps every k-th row with k = ⌈total / sample⌉. Copies of one position are adjacent in that order, so the kept row is replaced by the first row of its position (the newest-recorded copy), and a position kept twice (k = 1) is kept once. If the kept rows' value bytes exceed the 64 MiB cap, k grows until they fit (`truncated: true, truncatedReason: "bytes"`), so a cap thins the sample evenly instead of cutting off the older part. A second query fetches the kept copies by `(kafka_partition, kafka_offset, recorded_at)` within the window. Both run under one caller deadline (below). |
| `windowTotal` | response, `even` only | The number of **rows** in the window (redelivered copies included; counting positions would need the whole-window window function), labelled "rows" in the UI. Omitted for `newest`. |
| `sampleId` | response; request alternative to `from`/`to`/`sample`/`messages` | The sampled messages (key, value and header bytes; parse trees are not kept) and the compare result (§7.8) are kept in memory on the node for 5 min after last use, LRU, within `joxette.index.preview.sample-cache-bytes` (default 256 MiB of message bytes; with Java object overhead budget about twice that in heap). One `even` sample can hold up to 64 MiB, so about four such samples fit per node; small ones many more. A `sampleId` is bound to its topic, sample source (`general` / `entity`) and sample spec; a request for another topic or source with it is a `400`. A request with `sampleId` skips sampling and evaluates the same messages, so counts compare across edits; it reuses the compare results kept with the sample and looks up only types not yet compared for that sample (amended 2026-12-10). Unknown or evicted id: `410` with a new error code `ERR_SAMPLE_EXPIRED` (a typed exception added to `docs/error-handling.md`); the UI then re-samples silently. "Refresh sample" asks for a new sample. A node behind a load balancer without affinity just misses and re-samples. |
| `winners` | response, per message | `{<type>: <ordinal>}`: the deciding matcher's position for every type with an id. Needed because `matched` carries matcher ids, which new draft matchers don't have. |
| `compare` | request flag; response per message `stored`, totals `compare` | See §7.8. |
| `suggest` | request `{type}` (P1) or `{kind: "messageType"}` (P2); response `suggestions[]` | See §6.2. Computed inside the 10 s evaluation budget; skipped when less than 1 s is left (`suggestionsTruncated: true`). |
| `messageTypes` | request candidate (P2); response per message `messageType`, totals `typeHits: [{ordinal, hits}]` | Evaluates tagging rules (§9.2). Omitted: the stored rules. |
| `fieldIssues` | response per message (P2) | `{<field>: "coerced" \| "invalid" \| "non_scalar" \| "too_long" \| "duplicate_key"}` for every field in `skipped`, so the editor can say why. |
| Entity-table sampling | request on an `entity_only` topic (P1) | Today a `400`. Instead the window is sampled from the entity tables of the types the topic feeds: distinct positions (`topic`, `kafka_partition`, `kafka_offset`) of rows with `topic = ?` in the window, payload from any copy, same spreads and caps. Response flag `sampledFrom: "entity"` and per message `storedIn: <type>` (a type whose table holds it, for the record lookup of §6.1); the UI labels counts "only messages that matched an entity when recorded (unmatched ones were not stored)". |
| Supersede | header `X-Joxette-Preview-Session: <uuid>` | A newer preview with the same session id cancels the **evaluation** of the older one still running on that node (its loop already checks its time budget per message, and now a cancel token too). Sampling is shared, not cancelled: a newer request with the same session and sample spec while that sample is still being read attaches to the in-flight sampling and evaluates on its result, so a burst of edits during the first sample doesn't restart the query. A newer request with a different spec (mode or window changed) does cancel the older sampling. The older request answers `409 ERR_CONFLICT` with `reason: "superseded"`, which the UI ignores. |
| Executor API | server (P1) | `StreamQueryExecutor` gains `query(sql, params, Deadline deadline, CancelToken token)`: one caller deadline across several statements (both sampling queries and compare share the 10 s), and a cancel token that cancels the running statement (today `Run.abort` is private and only interrupting the caller aborts). |
| `reason` | every problem body (P1) | A generic `reason` extension on `JoxetteException` / ProblemDetail for machine-readable sub-cases (`superseded`, `sample-expired`, `stamp-not-registered`, `erasure-ledger-key-unset`, `erasure-ledger-key-missing`, …), documented in `docs/error-handling.md`. |

### 7.3 Request lifecycle

`useIndexPreview(topic, candidate, mode)`:

- **Debounce** 400 ms after the last draft change; picks, accepts, reorders and deletes send at once.
- **Latest wins:** at most one request in flight per editor. A newer draft aborts the in-flight `fetch`
  (`AbortController`) and sends its own request with the same `X-Joxette-Preview-Session` header, so the server stops the
  old work too (aborting a fetch alone doesn't stop a Spring MVC handler, and the timeline pool has 8 threads shared with
  every timeline user). Responses are matched to the draft revision they were made for and dropped if stale.
- **Stable sample:** the first request of a mode samples, every later one sends `sampleId`. Switching mode or window, or
  "Refresh sample", samples again. "Latest 500" therefore does not drift while editing; the sample line says
  "sampled at 10:58" and offers Refresh.
- **Caching:** TanStack Query key `['index-preview', topic, kind, scope, sampleId ?? sampleSpec, canonicalCandidate]`,
  `staleTime` 5 min, so undo/redo and toggling views reuse results. The stored ids of compare don't depend on the draft:
  the server computes them once per sample and keeps them with it (§7.2 `sampleId`), so edits never re-run that lookup.
- **Errors** keep the last good result on screen, marked stale (§14).

### 7.4 Limits shown

| Limit (server) | Shown as |
|---|---|
| `sample` ≤ 2000, `messages` ≤ 100 (1 MiB each) | The data toggle offers exactly 500 / 2000; the "This message" mode sends one. |
| 64 MiB of sampled values (`truncatedReason: "bytes"`) | "Sample thinned to 1,412 messages: values exceed 64 MiB" (`even`) or "only the newest 1,412 fitted" (`newest`). |
| 10 s evaluation (`truncatedReason: "time"`) | "Evaluated 1,630 of 2,000 messages within 10 s"; coverage numbers say "of 1,630". |
| Sampling query timeout (`503`) | "The preview timed out reading the window: try a shorter window." with Retry. |
| `windowTotal` (`even` only) | "sampled 2,000 messages, evenly spread over 71,782 rows". |

Counts are over messages, not rows: the sample keeps one row per position (the newest recorded copy, §7.2), so a
redelivered message counts once; only `windowTotal` counts rows. The stored-id comparison (§7.8) still reads every stored
copy.

### 7.5 Hits & misses view

- **Lanes:** one per stored message type (the general row's `message_type`; `(none)` for null), at most 12 lanes by
  count plus "other". Each event is a tick at its `timestamp`: **hit** in the colour of its deciding matcher
  (`winners`), **miss** (no id for the editor's type) hollow in the warning colour, **conflict** (the message has an
  entry in `conflicts` for this type) as a hit with an outline. Shape and outline carry the meaning, never colour alone.
  The lane caption gives "412 matched", "23 uncovered", "4 · 2 conflicts" as drawn.
- **Lanes by deciding matcher:** when no sampled message has a stored message type (a topic without tagging rules:
  every message would sit in one `(none)` lane), the lanes are instead one per deciding matcher, in list order, then
  "No <type> id" for the misses; captions "marketSet · 458 messages · 2 conflicts". A "Lanes by: deciding matcher /
  message type" switch above the lanes overrides the choice (local state, not in the URL).
- **Message card and mark key:** clicking a mark selects it (as before) and floats a read-only card next to the click:
  position, the draft's verdict lines and the value, with "Open in a tab". Esc, × or a press outside closes it; the
  selection stays. Selecting from a table opens no card.
- **Sample by panning:** panning or zooming the lanes samples the new view once the view has been still for 600 ms
  (the last change wins): the app's time window becomes the view (as panning the stream timeline does) and the
  preview switches to the Timeline window data (up to 2000 messages spread evenly, the existing window sample). A
  window sample's lanes show its window, so the view doesn't jump when the sample arrives. A supplied message
  (`data=message`) is never re-sampled. Going back to "Latest 500" uses the newest messages again.
- **Message tabs:** below the lanes, the tables are the first tab ("Messages"); each opened message gets its own
  closable tab (`partition:offset`, at most 10: opening another closes the oldest one not shown) holding the
  selected-message panel and its "Use as …" picks. A message opens from the card's "Open in a tab" or a table row's
  partition:offset button (which also selects it); a plain row click only selects. A supplied message (`data=message`)
  has a fixed first tab, shown by default. A tab outlives a new sample (the snapshot, with a note when the sample no
  longer holds it). Tabs are local state, not in the URL. Arrow keys / Home / End move between tabs, Delete closes one.
- **JSON folding:** every non-empty object and array below the root folds (▾/▸, `{…}  2 keys`, `[…]  3 items`), plus
  "Collapse all" / "Expand all", in the card and the tabs; a new message starts expanded. Under the legend a key names the mark shapes: solid line = id found, hollow = no id, outlined =
  matchers disagree (tagging: type found / no type). Each lane's events are kept in time order (the canvas hit test
  binary-searches them; a "latest N" sample arrives newest first).
- **Renderer:** the stream timeline's `StreamCanvas` with `CanvasLane.mode = 'events'` and `StreamEvent`s synthesized
  from the preview messages (`lane` = message type, `colour` = the deciding matcher's label or `miss`), plus
  `StreamLanes` for the gutter (pin and hide are local state). `ColourLegend` shows the matcher labels (`matcherLabel`:
  Name or `#<position>`) with the legend's hover highlight. The view uses the sample's own span as its time axis (`View`
  from first to last timestamp), not the global window.
- **Reuse needs new optional props (budgeted in P1):** `StreamLanes` requires `onReorder`, `onColour` and `lanesBy:
  LaneDimension`, and `ColourLegend` requires `dimension: LaneDimension` and `filters: FilterChip[]` (dim-chip
  semantics). P1 makes `onReorder` / `onColour` optional (absent: no drag, no colour picker), and widens the dimension
  props to `LaneDimension | { kind: 'preview'; label: string }` so a "deciding matcher" colour dimension can be named
  without pretending to be a timeline dimension; the legend's chip toggling is off when `filters` is absent.
- **Coverage table** under the lanes, as drawn: Message type | Messages | Caught by (`#1 · 412`) | Uncovered |
  Conflicts (`2 (#1 gives another id)`). A conflict row names the later disagreeing matcher and the winner from the
  `conflicts` entries (`winnerOrdinal`, `ordinal`), with the two ids on hover. Clicking a row filters the messages table
  to it.
- **Messages table** (TanStack Table with virtual rows): time, partition:offset, stored message type, draft id, deciding
  matcher, stored id(s) (§7.8), a marker for changed / conflict / miss / `indexFailed`. `show=` filters it. It is the
  accessible equivalent of the canvas (§13).
- **Per-rule stats** in the list rows come from `matcherHits` (wins per ordinal) and the `conflicts` entries.

### 7.6 By entity view

- One lane per draft id for the editor's type, ordered by message count, at most 20 lanes, then "+ 61 more" (one lane
  aggregating the rest), and a last lane "No fixture id" for uncovered messages, drawn as on the canvas.
- Ticks are coloured by deciding matcher, so a lane that mixes shapes (marketSet, resultSet, fixture) shows which
  matchers feed one entity. The legend lists matcher labels.
- Same renderer as §7.5 (`StreamCanvas` + `StreamLanes` + `ColourLegend`). Lane captions show the message count and,
  when compare is on, "3 messages had another id stored".
- It answers "what would this entity's own timeline look like" for the sample only; a link per lane opens the real
  entity timeline (`/entities/$entityType/$entityId/timeline`) for stored data.

### 7.7 Coverage summary

A one-line summary above the views, for the editor's type: "473 of 500 messages get a fixture id (94.6 %) · 23
uncovered in 1 message type · 2 conflicts · 27 would change from stored". In the tagging editor: "3 types found · 0
messages without a type · 12 would change type". In the indexed-field editor, a per-field table instead: name, type,
present (non-null share), skipped by reason (`fieldIssues`), sample values, and whether the field can stand in for a
timeline dimension (§10).

### 7.8 Stored vs draft

The save summary ("27 of the 2,000 previewed messages would get a different fixture id than the one stored") compares
the draft's id per message with what is stored **in the entity tables**, the same rows replay, the entity timeline and
the decode path read. It never reads `metadata`:

- index reads are off by default and rows recorded before the index, or scrubbed by an erasure, have no metadata;
- the entity rows are the stored truth the index mirrors (index spec §7.4), so they are also correct when reads are on.

How (`compare: true`, P1):

- **Per entity type** in the candidate, one query on the preview's timeline-pool connection:
  `SELECT kafka_partition, kafka_offset, entity_id FROM lake.main.entity_<type> WHERE topic = ? AND kafka_timestamp
  BETWEEN ? AND ? AND (kafka_partition, kafka_offset) IN (<the sample's positions>)`, bounded by the sample's own min
  and max `kafka_timestamp`. Positions are bound as a `VALUES` list. There is no bucket pruning: the stored id is the
  unknown. Entity tables are partitioned by `(bucket, epoch_month(recorded_at))` and sorted by `entity_id` within each
  partition, so after compaction a row group's `kafka_timestamp` min/max spans most of its month and the time bound
  prunes little: the query reads these narrow columns of the sample span's month partitions across all buckets. That is
  cheap only while the recent files are still small and uncompacted; on a large, compacted table even "Latest 500" can
  read a month of an entity table. The result is cached with the sample (§7.3), so it runs once per sample, and its
  timeout never fails the preview (below).
- **Message types** need no extra query: the sampling query also selects the general row's `message_type`
  (`stored.messageType`).
- **Budget:** compare shares the 10 s sampling timeout but cannot fail the preview: on timeout or error it is dropped
  and the response says `compare: {status: "timeout" | "unavailable"}`; the UI shows "stored ids not compared (the
  window is too large)" and the save summary omits that line.
- **Response:** per message `stored: {messageType, entities: {<type>: [ids]}}` (a list: copies of a message may have
  been stored with different ids) and totals `compare: {status, perType: {<type>: {changed, gained, lost}}}`, where for
  a message *changed* = stored ids non-empty and the draft id not among them, *gained* = none stored and the draft finds
  one, *lost* = stored ids and the draft finds none. Messages whose general row exists but whose entity row doesn't
  (never matched, erased, expired, truncated, quarantined) count as "none stored".
- **Erased ids (P3):** using the erasure ledger (§11.7), compare marks a draft id that the ledger lists
  (`erased: true` on the message); such ids are not counted as *gained*, and the summary says "N messages carry an erased
  id; a re-route would not restore it".

### 7.9 Header, key and value encodings

The preview evaluates stored messages, which differ from what ingest saw in known ways (`docs/metadata-index.md`,
"Preview" and "Header entity ids use the stored header text"). The editor states them where they matter:

- Header values that weren't UTF-8 are stored, shown, matched and picked as standard base64 text; ingest decodes them
  the same way, so header-sourced ids agree. A null header value is stored as `""`; for entity ids both are blank (no id),
  so they agree; for indexed header fields the preview shows `""` where ingest stores the field as `NULL`. Shown as a
  note in the header picker.
- Keys are the stored text (UTF-8, or base64). Keys recorded before the byte-exact key fix may be stored mangled; a
  key-source rule previews against the stored text.
- Values are fetched base64url by `/timeline/record`; `StreamJson`'s decoding (JSON, base64 of JSON, text, binary) is
  reused.

### 7.10 Selected message and results

The selected message panel (§6.1) shows, above the value, the draft's verdict: "fixture 14782025 by #1 (marketSet) ·
stored 14782025", or "no fixture id · stored 13375496 (would be lost)", the conflict list ("#3 gives 99001"), skipped
fields with reasons, and `indexFailed` ("building the metadata failed; ingest would record this message without
metadata").

## 8. Entity matcher editor

- Scope: one (entity type, topic) pair, as `SourceCard` today. The header explains first-match-wins for the type.
- The list, preview and suggestions of §5–§7, with `view=entity` available.
- **Save** opens the save summary dialog (canvas `ByEntity.dc.html`) whenever the draft changes routing (not for a
  pure rename):
  - title "Save 3 matchers for fixture?" and the forward-only sentence: "They apply to messages recorded **from now on**.
    Data already stored keeps the ids it was recorded with.";
  - from the current preview (the dialog waits for an in-flight preview of this draft, with a spinner, and says so if
    the latest preview failed): changed ids vs stored (§7.8: "27 of the 2,000 previewed messages would get a different
    fixture id than the one stored", with gained/lost in a tooltip), conflicts ("Matcher 3 conflicts with matcher 1 on 2
    messages — matcher 1 still wins"), uncovered by message type ("23 coverage messages stay without a fixture id");
  - when the preview is truncated or compare was skipped, the numbers say "of the 1,630 evaluated" or the line is
    omitted with the reason;
  - actions: Cancel, Save, and (P3) "Save, then re-route a window…", which saves and on success opens the re-route
    dialog (§11.14) prefilled with the preview's window (Timeline window mode) or the last 24 h.
- A rename-only draft skips the compare lines (names aren't in the stamp and change no stored row) but still confirms in
  one line: "New fixture rows recorded from now on get the message type 'marketSet v2' instead of 'marketSet'" (a
  matcher's Name is written as new entity rows' `message_type`, `MessageRouter.routes`, which entity replay's
  `message_types` filter reads).
- When the topic's mode is `general`, the editor still works but shows the banner "This topic records in general mode:
  matchers run once its mode is both or entity_only" (the preview's `entities` warning), and Save says the same.

## 9. Message tagging rules editor (P2)

### 9.1 Model change

`topic_message_type_matchers` is keyed by `(topic, message_type)` and ordered by `rowid`: a rule *is* its label, labels
are literal, edits keep a rule's position and there is no reorder. The canvas needs ordered rules and a rule whose
extracted value is the type ("header `__TypeId__` · fallback"). P2 rebuilds the table the way index spec §4.3 rebuilt
`entity_source_matchers` (one transaction on the shared connection; existing order by `rowid` becomes `ordinal`):

```sql
CREATE TABLE topic_message_type_matchers (
    id            INTEGER PRIMARY KEY DEFAULT nextval('seq_topic_message_type_matchers'),
    topic         VARCHAR NOT NULL,
    ordinal       INTEGER NOT NULL CHECK (ordinal >= 0),
    message_type  VARCHAR,          -- the literal label; NULL unless label_from = 'literal'
    label_from    VARCHAR NOT NULL DEFAULT 'literal' CHECK (label_from IN ('literal', 'value', 'firstKey')),
    id_source     VARCHAR NOT NULL CHECK (id_source IN ('key', 'value', 'header')),
    id_expression VARCHAR,
    UNIQUE (topic, ordinal),
    CHECK ((label_from = 'literal') = (message_type IS NOT NULL))
);
```

- Evaluation (unchanged for `literal`): rules run in `ordinal` order; the first that extracts a non-null value wins.
  With `literal` its `message_type` is the label; with `value` the extracted text is the label when it is 1–128
  characters of `[A-Za-z0-9._:/-]`, otherwise the rule counts as not matching and evaluation continues (so an odd value
  can't create unbounded labels).
- `firstKey` (the canvas's "key of `$` (first object key)"): `id_source` must be `value` and `id_expression` is
  empty (`400` otherwise). The label is the first key, in document order, of the top-level JSON object of the value,
  read from the message's single shared parse (`ParsedValue`, index spec §5.3). A value that is not a JSON object
  (array, scalar, invalid JSON, not UTF-8), an empty object `{}`, or a document the strict parse rejects (a duplicate key
  anywhere, `StrictDuplicateDetection`) yields no label, and evaluation continues with the next rule. The key must pass
  the same 1–128 character `[A-Za-z0-9._:/-]` check as a `value` label, else no label. Document order is the order
  Jackson's tree keeps (`ObjectNode` preserves insertion order), so it is the order of the bytes as recorded.
- API, mirroring index spec §4.4: `GET /v1/topics/{topic}/matchers` gains `id`, `ordinal`, `labelFrom` and `ETag`;
  new `PUT` (ordered list, `If-Match`), `POST` with `position`, `PATCH …/{id}`, `DELETE …/{id}`. `DELETE
  …/{messageType}` (non-numeric) and the label upsert of `POST` stay one release, deprecated as in index spec §4.6.
  At most 32 rules; exact duplicates (same source, expression and `labelFrom`, whatever the labels: the second rule can
  never win, as for entity matchers) are a `400`. As in `docs/metadata-index.md`, a stored pair of duplicates makes a
  `PUT` of the list as stored a `400` naming both, until one is removed.
- **Rolling upgrade and downgrade** (release note, as index spec §12): an older node's `upsertTopicMatcher` relies on
  `ON CONFLICT (topic, message_type)` and fails once the table is rebuilt, and an older router reads `NULL` labels for
  `value` / `firstKey` rules (it would tag nothing where new nodes tag). So: finish the rolling upgrade before editing
  tagging rules, and use `value` / `firstKey` rules only after it. P2 ships this as a release note only. An enforced
  cluster-wide gate (the API refusing tagging writes while a live node lacks `tagging-rules-v2`, `409 ERR_CONFLICT`
  `reason: "rolling-upgrade"`) needs shared `node_capabilities` and is **blocked** on §19. A downgrade past P2 requires
  deleting `value` / `firstKey` rules and making literal labels unique per topic first.
- Tagging rules are not part of the stamp (index spec §7.1), so saving them changes no metadata; it changes the
  `message_type` of new general rows and of new entity rows whose matcher is unnamed.

### 9.2 Editor

- The list shows, per rule, the label (or "label from value"), source and expression, and from the preview the labels
  it produced ("marketSet · resultSet · fixture · 477 of 500") or "never reached in the preview".
- The preview uses `messageTypes` (§7.2): lanes per **draft** type in hits & misses; misses = messages without a type.
  Compare (`stored.messageType`) gives "12 would change type". No By entity view.
- Suggestions: discriminators (§6.2); when the sample's values are mostly single-key objects whose keys differ, the
  first suggestion is a `firstKey` rule.
- Save summary: changed types vs stored, untyped messages; "Save, then re-route a window…" with the `messageTypes` scope
  preselected.

## 10. Indexed fields editor (P2)

- The list (display order only; a reorder changes nothing stored, index spec §7.1) with name, source, expression and
  type. A stored field's type is locked: the type control is read-only with "A field's type can't change (it would break
  its statistics); add a new name instead" (index spec §6.2). Renaming a stored field is delete + add, so the editor
  offers "Rename" as exactly that, warning that readers treat the new name as a new field.
- Preview per §7.7: per-field presence, skips by reason, sample values; `warnings[]` (type changes against history or
  sibling topics, the `409` cases) block Save on the named row.
- **Timeline benefit hint**, computed locally by the read rule of index spec §8.1: `string`, `long` and `boolean` value
  fields and `string` header/key fields can stand in for a timeline dimension; `double` and `timestamp` never do
  ("stored for queries, but the timeline will keep decoding this path"). With index reads on, the `indexed.substitutes`
  hint of `/timeline/fields` confirms it per path. With `joxette.index.enabled=false` (`/config/runtime`), a banner says
  "Indexed fields are stored in the config but nothing is written until the metadata index is enabled".
- Caps from `/config/runtime` (`joxette.index.max-fields-per-topic`, `max-members`); the counter "7 of 16 fields · 9 of
  32 members (2 entity types count one each)" follows index spec §5.7.
- Save: `PUT …/index/fields` with `If-Match`; "Save, then re-index a window…" opens the re-route dialog with the `index`
  scope (§11.2), which rewrites the window's metadata, on `general` topics too. On a topic with entity rules it also
  re-routes ids where they differ from today's matchers; the dialog says so (§11.14).

## 11. Re-route a window (P3, blocked on shared coordination state)

**Status: single-process build shipped per the 2026-12-12 delta (`2026-12-12-rebuild-single-process-design.md`); cluster still blocked on §19.** The cluster text below: the job's claim, leases, acknowledgements, rule reports, runner lease, ledger reads across nodes and
`complete_from` all need state shared by every node, which today's per-process config database doesn't provide
(Background). P3 is planned only after the follow-up spec "shared coordination state for clusters" settles that; §19
lists exactly which tables must be shared. The design below is written against that shared store and is otherwise
complete. On a single-process deployment it works without the follow-up, but P3 ships for both at once.

### 11.1 What it does

For one topic and a window `[from, to)` of `kafka_timestamp`, the job makes the stored rows equal to what ingest would
write for those messages **with the rules saved now**:

- entity rows of every entity type the topic feeds (right id, bucket and `message_type`; rows added for newly matched
  messages, removed for messages that no longer match);
- the general rows' `message_type` (tagging rules) and `metadata` (entities, matched, fields, stamp);
- `known_entities` for every id it touched (§11.9).

It never changes the rules, and it never touches rows outside the window, rows of other topics, or entity types the
topic no longer feeds (except to read them as sources, §11.3).

### 11.2 Scope

`scope` is a non-empty subset of:

- `index` — allowed when the topic's pinned plan has entity rules or indexed fields. It rewrites the entity rows of
  every entity type the topic's current config routes (`MessageRouter.routedEntityTypes(topic)`) and the general rows'
  `metadata`. All routed types are always processed together (settled, §18: no per-type mode), because a general row's
  `metadata.entities` holds all of them. On a topic with no routed types (a `general` topic with indexed fields) it only
  rewrites the general rows' `metadata`: a fields re-index. On a topic with entity rules, a re-index after a fields-only
  change also re-routes ids wherever the stored ids differ from today's matchers; the dialog says so and the estimate
  shows the id-change line (§11.14).
- `messageTypes` — the general rows' `message_type`, plus entity rows' `message_type` under this rule: the job
  re-evaluates the message with the pinned rules and updates `message_type` only on stored entity rows whose (type,
  position, `entity_id`) equals the pinned winner **and** whose pinned winning matcher is unnamed (those inherit the
  general label). Every other entity row is left as it is (its id may be one today's matchers no longer produce; fixing
  that is the `index` scope's job). It is allowed on a topic with **no** tagging rules: every desired label is then
  `NULL`, which clears `message_type`s left by rules since deleted.

Where an unnamed winner's entity row needs a general label and the `messageTypes` scope is not selected, the label is the
general row's **stored** `message_type`. On `entity_only` topics (no general row) the label is always computed with the
pinned tagging rules on the payload, as ingest does.

### 11.3 Source messages

- **`both` and `general` modes:** the general table `lake.main.general_<topic>`; every row in the window is a source
  message (copies of a redelivered message are processed together, by position).
- **`entity_only`:** there is no general table. Source messages are the distinct positions `(topic, kafka_partition,
  kafka_offset)` of the topic's rows within the window in the entity tables of its routed types **and** of any extra
  `sourceTypes` named in the request (for example a type the topic was routed to before: "move this topic from type C to
  type A and backfill A"). Extra source types are read-only: their rows are never rewritten. The payload is taken from
  any copy. Messages that matched no entity type were never stored and can't be recovered (the canvas note). A message
  whose stored rows in the routed types would all disappear under the new rules, and that has no row in an extra source
  type, is **left as it is** and counted `keptUnmatched`: deleting would destroy its only stored copy.
- **Rows without a source:** entity rows of the window whose position has no general row (general retention shorter
  than the entity type's, a topic truncate, a quarantined partial write) are never touched; counted `noSource`. The
  dialog warns when the window starts before the general table's oldest row (`/timeline/range`).
- **`recorded_at` of an inserted entity row:** the oldest `recorded_at` among the stored entity rows it replaces at that
  position (any routed or source type); without one, the oldest general copy's. Entity partitions and retention keep
  following the original recording time, and a re-route never extends a row's life.
- **Metadata of `entity_only` entity rows:** the pinned plan's metadata, as ingest writes it on entity rows (index spec
  §5.6), under the same conditions as §11.6; otherwise `NULL`.

### 11.4 Planning

Planning runs once per job (and again for a chunk whose inputs changed, §11.5 step 4), on the job connection, with no
locks and no pause:

1. **Positions:** one narrow scan of the source (`kafka_timestamp`, `kafka_partition`, `kafka_offset`, `recorded_at`)
   into a temporary table `rr_positions` on the job connection. Chunk boundaries are positions in
   `(kafka_timestamp, kafka_partition, kafka_offset)` order, so a chunk can be split down to a single message, also
   inside one millisecond. The window is refused above `joxette.reroute.max-window-messages` (default 10 000 000
   positions), which bounds the temporary tables.
2. **Stored rows S:** for each routed type (and extra source type), **one** scan of the entity table for the whole
   window: `topic = ? AND kafka_timestamp BETWEEN <window bounds>` joined with `rr_positions`, projecting position,
   `entity_id`, `bucket`, `recorded_at`, `message_type` and `metadata` into `rr_stored_<type>`. No bucket pruning (the
   stored id is the unknown) and no `recorded_at` slack (settled, §18: the entity writer stamps `recorded_at`
   separately from the general writer, so a slack would miss rows). Entity tables are sorted by `entity_id` within
   `(bucket, epoch_month(recorded_at))` partitions, so after compaction a row group's `kafka_timestamp` range spans most
   of a month and this scan reads the narrow columns of the window's months across all buckets. Doing it once per type
   per job, instead of once per chunk, keeps that cost to one month-range scan per type.
3. **Plan snapshot:** the DuckLake snapshot id the scans read (`current_snapshot()`), kept for the job (and advanced by
   every re-plan, §11.5 step 4).

The temporary tables live only on the job connection and spill to DuckDB's `temp_directory`. The job requires it to be
set (default `<data dir>/duckdb-tmp` when unset) and bounds it with `max_temp_directory_size` =
`joxette.reroute.temp-max` (default 4 GiB). Both are instance-wide DuckDB settings, so they bound every spilling query,
not only the job's; the job refuses to start when the setting in force is smaller than its estimate (positions ×
about 200 bytes per routed type). A runner restart loses the tables: **resume always re-plans** (§11.4 from step 1 for
the remaining part of the window).

### 11.5 Applying a chunk: brief cluster-wide pauses

DuckLake fails a commit that deletes from or updates a table another transaction appended to meanwhile. A live topic
appends to its general table about once per batch timeout (1 s), and every topic feeding an entity type appends to that
type's table, on whichever nodes record them. A chunk apply therefore can't win commit races on a busy topic in a
cluster. Instead each chunk is applied while recording of the affected topics is briefly paused **cluster-wide**
(decision, §18):

1. **Compute** D for the chunk in Java, from the chunk's source messages (read on the job connection by position) and S
   from `rr_stored_*`, with the pinned rules (§11.11) through the router's own code (`MessageRouter` snapshot
   evaluation: `MessageIndexer`, the `Label` rule, `computeBucket` with the pinned bucket count), so a re-routed row is
   what ingest would write for that message now, apart from the stored-text caveats of §7.9. D = per (type, position)
   one entity row `{entity_id, bucket, message_type, metadata, recorded_at}`. A stored row matches D when its (type,
   position, `entity_id`, `bucket`) equal a desired row's; copies of a redelivered message that match are all kept
   (duplicates stay harmless, deduplicated on read).
2. **Lock, all or nothing** (`CompactionLockManager.tryAcquireExclusive`, which also excludes same-process holders, as
   truncate, GDPR delete and retention use it), in a fixed order: `entity:<type>` for the routed types sorted by name,
   then `topic:general_<normalized topic>` (`CompactionLockManager.targetForLakeTable`) when the table exists. If any
   lock is busy (a merge, retention, an erasure, a truncate), every lock already taken is released before backing off;
   `WAITING_LOCK` holds no locks. After `joxette.reroute.lock-wait` (default 10 min) the job stops as `INTERRUPTED`
   (resumable).
3. **Pause the affected topics:** the job's topic plus every topic currently mapped to any routed type with a mode that
   writes entity rows (recomputed per chunk from `entity_source_mappings`).
   - **Lease:** one row per topic in the shared table `recording_pauses (topic, job_id, generation BIGINT, starts_at
     TIMESTAMPTZ, expires_at TIMESTAMPTZ, PRIMARY KEY (topic, job_id))` (§19). `starts_at` = now +
     `joxette.reroute.pause-notice` (default 300 ms, at least the poll interval plus 50 ms), `expires_at` = `starts_at` +
     `pause-max` + 1 s. It is independent of the operator's `topic_configs.paused` flag, which is never touched: a
     recorder records only while neither applies.
   - **Delivery:** every node polls `recording_pauses` every `joxette.reroute.pause-poll` (default 200 ms, allowed
     100–250 ms) on its own `duplicate()` connection (`pauseLeaseDuckDbConnection`), never on the shared monitor; the
     poll is one indexed read of a tiny table. In `pekko-management` mode the job also publishes a cluster event
     `maintenance-paused`, and the poll remains the fallback; in `catalog` mode `ConfigEventBus` is process-local, so the
     poll is the mechanism. Because leases start in the future, the notice latency is spent before `starts_at` and not
     out of the pause budget.
   - **Gate, per (node, topic):** one `PauseGate` object per topic per node, shared by every `TopicRecorder` of that topic
     on the node (partition-assigned recorders included). Recorders pass it in front of routing
     (`TopicRecorder.buildWriteBatch`, before `router.snapshot()`): records already polled stay buffered, unrouted.
     `enter()` checks the gate and increments the in-flight counter **atomically** (under the gate's lock; a closed gate
     makes the caller wait outside the lock), and `close()` takes the same lock, so no batch can pass the check after
     the node has acknowledged. The lease poller closes the gate at `starts_at` and opens it at `expires_at` (or earlier on
     resume). A recorder created while a lease is active (actor restart, rebalance, operator resume, newly mapped sibling
     topic) attaches to the existing gate and therefore starts closed.
   - **In-flight accounting** (also the basis of §11.11): `WriteBatch` gains `routingGeneration` (the router snapshot it
     was routed with). Each node keeps a per-(topic, generation) in-flight counter, incremented by `enter()` and
     decremented in a `finally` once the batch has been committed or dropped **and** its `known_entities` upsert has
     finished or failed, so a batch blocked in `writeChannel.submit` (backpressure) is still counted and no failure path
     can leak a count.
   - **Rebalances mid-pause:** records buffered behind a closed gate for partitions revoked meanwhile are routed and
     written after the resume while the new owner also receives them: harmless duplicates, deduplicated on read. A 2 s
     gate is far from `max.poll.interval.ms` (5 min), since the poll thread only blocks once `batchWeighted`'s buffer
     fills.
   - **Acknowledgement:** a node acknowledges the pause for a topic once its gate is closed and that topic's in-flight
     counters are all 0, by writing `recording_pause_acks (job_id, generation, node, topic, acked_at)`. Nodes that don't
     record the topic acknowledge at once. The job polls the acks on its own connection every 20 ms until every **live**
     node (§11.11) has acknowledged every affected topic.
   - **Sink health first:** a pause is not started while any live node reports a non-HEALTHY write sink
     (`DuckLakeWriteChannel` DEGRADED or FAILED, reported with its rule reports, §11.11) for an affected topic: the job
     waits as `WAITING_SINK`, because such a node can't drain its in-flight batches.
   - **Caps and budgets:** a pause lasts at most `joxette.reroute.pause-max` (default 2 s) from `starts_at` to the
     resume. Within it, the acknowledgement phase has its own budget `joxette.reroute.pause-ack-max` (default 750 ms):
     draining the affected topics' queued batches behind every other topic's batches in the single write channel is
     load-dependent, so it is measured and reported separately (`joxette.reroute.pause{phase=ack|apply}`). If the
     acknowledgements miss their budget, the pause ends at once (no apply) and counts as a **pause failure**; after
     `joxette.reroute.max-pause-failures` (default 10) consecutive ones the job stops as `INTERRUPTED` with the lagging
     nodes and topics named. The next pause starts no sooner than `joxette.reroute.pause-min-gap` (default 5 ×
     `pause-max` = 10 s) after the previous one ended, whatever the reason for the previous one (apply, overrun, failure,
     re-plan, retry), so recording of the affected topics is paused at most about 1/6 of the time while the job runs,
     and consumer lag stays bounded by about one pause.
   - **Pause set cap:** at most `joxette.reroute.max-paused-topics` (default 20) affected topics. Above it `POST` is a
     `400`, and a chunk that finds more (a mapping added mid-job) stops the job as `INTERRUPTED`.
   - **Throughput:** one apply per cycle of at most 12 s. With chunks of about 5 000 messages (what a 1–1.25 s apply
     budget typically fits on local disk), that is about 1.5 M messages per hour, so a 10 M-position window takes about
     7 hours with recording of the affected topics paused about 1/6 of that time. The dialog shows this estimate (§11.14).
   - **Go / no-go for the defaults:** P3's performance test runs on S3 with a Quack and a PostgreSQL catalog and a loaded
     write channel, and must show that the acknowledgement phase fits `pause-ack-max` and a minimal apply (delete + insert
     on the entity tables, update on the general table, `known_entities` deltas) fits the rest of `pause-max`. If not,
     the defaults are raised (keeping the 1/6 duty cycle through the gap) before P3 ships; the 2 s default is not shipped
     unmeasured.
4. **Apply**, in one DuckLake transaction on the job connection, inside the pause:
   - **Change check:** if any in-scope table (`general_<topic>`, the routed types' and extra source types' entity
     tables) had a commit that **deleted or updated rows** since the job's plan snapshot, the inputs may be stale. Only
     those change kinds count (in DuckLake's snapshot change list, `tables_deleted_from` and inlined deletes; an update is
     a delete plus an insert): S is keyed by logical columns, so file rewrites (merges, inlined-data flushes) and appends
     never invalidate it (appended rows were routed with the saved rules, §11.11, and are left alone). Nothing in the
     repo reads the change list today, so the exact change-kind names are verified on the pinned DuckLake build by a
     probe test before P3 relies on them. A plan snapshot that no longer exists (expired by compaction's snapshot
     expiry) counts as changed. On a change the job ends the pause (no apply), releases its locks, **re-plans all
     remaining chunks in one pass** (§11.4 steps 1–2 for the rest of the window, one scan per type), advances its plan
     snapshot and continues.
   - read the deletion ledger **now**, after the locks (§11.7), and the types' retention cutoffs and truncation
     watermarks (§11.8);
   - drop from D every row whose (type, id) is erased (`skippedErased`), whose `recorded_at` is older than its type's
     retention cutoff (`skippedExpired`) or older than its type's truncation watermark (`skippedTruncated`);
   - delete S \ D by exact row identity (`topic`, position, `entity_id`, `recorded_at`), with the chunk's
     `kafka_timestamp` bounds in the predicate for pruning;
   - insert D \ S;
   - `UPDATE` in place the rows of S ∩ D whose `message_type` or `metadata` differ;
   - update the general rows per §11.6;
   - commit.
   - Then, still inside the pause, write the `known_entities` deltas (§11.9) on the shared connection
     (`synchronized(duckDB)`; one DuckDB transaction can write only one attached database). If they don't finish before
     the gates reopen on their own clocks (`expires_at`), ingest upserts can interleave: the job finishes the deltas
     anyway and sets `knownEntitiesApproximate`.
5. **Resume:** delete the lease rows and publish `maintenance-resumed`; then release the locks, but only once the apply
   transaction has ended (below).
6. **Budget:** the apply must commit within what is left of `pause-max` after the acknowledgements. If it doesn't, the
   job cancels its statement (DuckDB interrupt through the job connection's cancel handle), waits for the rollback to
   end, resumes recording, halves the chunk and retries. Chunks start at 2 000 messages and are resized after each apply
   to take about half the budget (at most `joxette.reroute.chunk-messages`, default 50 000). A single message that can't
   be applied within the budget fails the job (`error.reason = "chunk-too-slow"`).
7. **Backstop:** a commit conflict (an appender the pause didn't cover: a topic mapped after the pause set was computed,
   a node that joined during the pause) retries the chunk up to 5 times with backoff (200 ms, doubling), then halves
   it; after `joxette.reroute.max-chunk-attempts` (default 20) the job stops as `INTERRUPTED`.

**Lock lifetime (the erasure proof depends on it).** The locks are released only when the apply transaction has
actually ended (committed or rolled back), never when the job merely stops waiting for it. Cancel, the budget, an
interrupt or a node shutdown cancel the statement and wait; if the native call doesn't return within the lock-hold bound
(`joxette.reroute.apply-end-wait`, default 10 min), the job thread gives up waiting and a completion callback on its own
virtual thread releases the locks when the transaction does end (the `releaseLater` pattern of
`CassetteLifecycleService.onDrain`), with a WARN. A user cancel never interrupts a running apply; it takes effect between
chunks.

**Crashes during a pause.** Recording always resumes on its own:

- **The job's node dies:** the leases expire. Each recorder reopens its gate when `expires_at` passes **or** when
  `pause-max` + 1 s have passed on its own monotonic clock since it closed the gate, whichever comes first, so clock
  skew between nodes can't extend a pause. Its locks expire with their TTL (`compaction_locks.expires_at`) as for any
  dead holder (`cleanLocksForDeadInstances`). The job is `INTERRUPTED` (§11.12).
- **A recorder node dies:** it never acknowledges; the acknowledgement phase hits `pause-ack-max`, the pause ends (a pause
  failure), and the chunk is retried after the gap. Once the node stops being live (§11.11) it no longer counts. Its uncommitted batches are lost
  with it and redelivered by Kafka to another node, which routes them with the saved rules.
- **Stale leases** (a job that died before deleting them) are ignored once expired and deleted by the next lease write
  or the job cleanup (§11.12).

A chunk is idempotent: re-running it against its own result finds D = S and writes nothing, so a resumed or repeated job
is safe.

### 11.6 General rows: the metadata invariant

Every path that changes entity rows while general rows stay must keep index and decode in agreement (index spec §8.3).
The job uses one rule per source message, decided in the apply transaction:

- **Write new metadata** (the pinned plan's JSON through `from_json(?, '<schema>')::VARIANT`, exactly as the writers
  bind it, index spec §5.2) when all of these hold: `joxette.index.enabled`, the topic's pinned plan is usable, its stamp
  is in `metadata_index_stamps` with `written_from` set (checked at job start and again before each chunk; the scrub gate
  of `IndexedTopics` keys on it), and every routed type's entity rows at that position now equal D (nothing of the
  message was skipped as erased, expired or truncated, and it isn't `keptUnmatched`).
- **Otherwise set `metadata = NULL`** if it isn't already (the same effect as the erasure scrub): the row falls back to
  decoding, whose probes read the entity rows as they now are.
- Only rows whose `metadata` or `message_type` actually differ are updated (compared in Java on parsed values), so
  unchanged rows cost nothing but the read. With the index enabled, though, nearly every row of the window gets a new
  stamp: an `index` job then rewrites the window's general files (compaction-sized, as the canvas says).
- Entity rows inserted or updated by the job carry the same metadata text as their general row, or `NULL` under the
  second rule (index spec §5.6).
- `metadata_index_stamps.written_from` is a flag, not a time bound: after a job, rows recorded before `written_from`
  carry the stamp. Nothing reads it as a time (the scrub gate only tests that it is set); `docs/metadata-index.md` says
  so.
- The job is a fifth path that removes entity rows while general rows stay, next to the four of index spec §8.3 (GDPR
  delete, entity retention, entity truncate, entity-type delete), and it keeps their invariant in the same transaction;
  `docs/metadata-index.md`'s list is extended accordingly. On a topic without a written stamp (`IndexedTopics`), no
  general row carries metadata, so the job neither reads nor nulls it there.
- Re-routed rows are history: they are not published on the live recording bus, so open follow sessions don't see them.
- Out of scope, as the index spec's known item for erasure: entity rows of types the topic no longer routes keep their
  metadata naming old ids of other types; no read uses those members (index spec §14 q11).

### 11.7 Erasures must not be undone: the deletion ledger

An erasure (`DELETE /v1/cassettes/entities/{type}/{id}`) deletes the id's entity rows and `known_entities` row and scrubs
the general rows' metadata, but the general rows stay, payload included. Re-computing ids from them would re-create the
erased entity. P1 therefore adds an **erasure ledger**, plain DuckDB tables next to the other config tables (truncations
use the same "complete from" time, §11.8).

**Scope of the guarantee in P1.** The ledger lives in the main (config) database of the process that serves the erasure
(Background). On a **single-process** deployment, "an erased id is never re-created" holds for every path this spec adds.
On a **clustered** deployment it is best-effort per node: an erasure served by node B is recorded only in B's database,
and a job or preview on node A doesn't see it. It becomes cluster-wide when the ledger tables move to the shared store
(§19). P1's release notes and `docs/metadata-index.md` say so.

```sql
CREATE TABLE IF NOT EXISTS entity_erasures (
    entity_type  VARCHAR NOT NULL,
    key_id       VARCHAR NOT NULL,     -- which ledger key made the digest
    id_digest    BLOB    NOT NULL,     -- HMAC-SHA-256(key, entity_type || 0x00 || entity_id); never the id itself
    erased_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (entity_type, key_id, id_digest)
);

CREATE TABLE IF NOT EXISTS entity_erasure_ledger_info (
    installed_at  TIMESTAMPTZ NOT NULL,  -- one row, written when the first P1 node creates the tables
    complete_from TIMESTAMPTZ            -- set once every live node records erasures and truncations (below)
);

CREATE TABLE IF NOT EXISTS node_capabilities (
    node          VARCHAR PRIMARY KEY,   -- the instance id
    capabilities  VARCHAR[] NOT NULL,    -- e.g. ['deletion-ledger']
    updated_at    TIMESTAMPTZ NOT NULL
);
```

**Digest and keys.** A plain hash of a low-entropy id (order numbers) is reversible by brute force, so digests are keyed:

- `joxette.security.erasure-ledger-key` (`<keyId>:<secret>`, secret ≥ 32 bytes base64) is the current key; new rows are
  written with it. `joxette.security.erasure-ledger-previous-keys` lists retired keys in the same form. Key ids match
  `[a-z0-9-]{1,32}`. Every node that serves erasures, previews (`erased`, §7.8) or re-route jobs needs the keys, not
  only compaction nodes.
- The secrets never appear in `/config/runtime`, logs or `/health` (only key ids do).
- A configured key that is malformed (no `<keyId>:`, a key id outside the pattern or `derived`, a secret that is not
  base64 or shorter than 32 bytes) fails startup with a message naming the property and the key id, never the secret
  (amended 2026-12-10). An unset key is not an error (below).
- Digests must be stable across restarts and nodes, so there is no random per-process key (unlike the cursor signing
  key). When no key is set, erasures are **never blocked**: rows are written with a fixed derived key (key id
  `derived`, secret = SHA-256 of the constant `joxette-erasure-ledger-v1`) and a startup WARN says the ledger is guessable
  until a key is configured.
- **Checks try every known key:** for each candidate (type, id) the job computes the digest under the current key, every
  previous key and `derived`, and looks the digests up by key (`WHERE entity_type = ? AND (key_id, id_digest) IN (…)` for
  the chunk's candidate ids; the ledger is never pruned, so it is never loaded whole). A hit under any key counts as
  erased.
- **Rotation:** add the new key as current and move the old one to `previous-keys`. Old rows stay valid because rows
  record their `key_id`; they can't be re-keyed (the ids are not stored), so a key must stay configured as long as rows
  with its `key_id` exist. If `entity_erasures` holds a `key_id` (other than `derived`) that no configured key provides,
  those erasures can no longer be checked: the service still starts and erasures keep working (they are never blocked),
  but a startup WARN names the missing key ids, `/health` reports them (`erasureLedger.unknownKeyIds`), and
  `POST /reroute-jobs` refuses with `409 ERR_CONFLICT` (`reason: "erasure-ledger-key-missing"`) until the key is
  configured again.
- **Re-route jobs require a configured key:** `POST /reroute-jobs` answers `409 ERR_CONFLICT` (`reason:
  "erasure-ledger-key-unset"`) while only `derived` is available. Rows written under `derived` before a key was set are
  still checked.

**Order and proof.**

- **Erasure writes the ledger first:** the GDPR delete inserts its row (`ON CONFLICT DO NOTHING`, shared connection)
  **before** taking compaction locks and deleting (today `deleteEntityFromCassette` takes the lock first; P1 moves the
  ledger write ahead of it). If the delete then fails, the entry only blocks re-creation of an id someone asked to erase,
  and the request is repeated anyway (it is idempotent).
- **The job reads the ledger inside the apply transaction, after taking its locks** (§11.5 step 4), on the job
  connection (a DuckDB transaction may read `main` while it writes `lake`); there is no earlier read on the shared
  connection. Both orders are then safe: an erasure that finished first is in the ledger and its id is skipped; an erasure
  that starts after the job's ledger read can't proceed while the job holds `entity:<type>` (every erasure path takes
  that lock first with `tryAcquireExclusive` and answers `409` when it is held, as during a merge), and the job holds it
  until its apply transaction has ended (§11.5, lock lifetime). The erasure is repeated after the chunk, and its delete
  removes every row of the id, including rows the job just inserted, because erasure deletes by `entity_id` across the
  whole table (`docs/metadata-index.md`, "Erasure is not bucket-pruned") and scrubs the general rows at their positions.
  An erasure request during a running job can therefore get `409` and must be repeated, as during a compaction merge;
  the job releases its locks between chunks.
- A message whose id is erased keeps no entity row for that type, and its general row gets `metadata = NULL` (§11.6).
- The preview's `erased` flag (§7.8) discloses that an erasure happened for an id present in a sampled message. That is
  acceptable behind the API key (§5.7), and stated in the API docs.

**Deletions the ledger doesn't know (decision, §18).** Erasures made before P1, and erasures served by not-yet-upgraded
nodes during the P1 rolling upgrade, are not in the ledger:

- **Blocked on §19** (needs shared `node_capabilities` and `entity_erasure_ledger_info`): every node writes its
  capabilities (`deletion-ledger` from P1 on) to `node_capabilities` at startup and with each heartbeat. P1 writes its
  own row and `installed_at` only; `complete_from` is first computed by P3. A node that observes every live node (§11.11) with the capability, and `complete_from` unset, sets
  `complete_from` = now. From then on every erasure and truncation is recorded.
- A job whose window starts before `complete_from` (or while it is unset) is refused (`400 ERR_VALIDATION`, field
  `confirmPreLedgerErasures`) unless the request carries `confirmPreLedgerErasures: true`. The dialog shows a warning
  with a checkbox naming the risk ("Erasures and truncations made before <complete_from> are not recorded: re-routing
  this window can re-create entities that were erased or truncated then. I have repeated those erasure requests or
  accept the risk.") and sends the flag only when ticked; the flag is stored on the job row.
- Release notes (P1): finish the rolling upgrade promptly; repeat erasure requests made before or during it
  (idempotent: they now record the ledger entry).
- The ledger is never pruned in v1 (rows are about 80 bytes); ingest does not consult it (new messages are new
  processing, as today).

### 11.8 Retention and truncation

- **Retention:** the job never inserts an entity row older than its type's retention cutoff (`skippedExpired`), computed
  at apply time, so it can't bring back data retention was about to delete or just deleted. Retention and the job
  serialize per chunk through the compaction locks. General retention is not affected: the job only updates general
  rows.
- **Truncation:** an entity truncate (`POST /cassettes/entities/{type}/truncate`, which deletes every row of the type)
  leaves the general rows, from which the job would re-create the rows. P1 adds a watermark table `entity_truncations
  (entity_type VARCHAR, incarnation TIMESTAMPTZ, truncated_at TIMESTAMPTZ)`, where `incarnation` is the type's
  `entity_type_configs.created_at`. It is written **after** the delete succeeded (shared connection); if that write
  fails, the truncate answers `503` with `reason: "truncation-not-recorded"` and is repeated (idempotent: it deletes
  nothing more and writes the watermark). The ledger keeps its write-before rule; a watermark doesn't need it, because
  it guards only rows the truncate actually deleted. The apply skips every desired row whose `recorded_at` is older than
  the newest `truncated_at` of the type's **current** incarnation (`skippedTruncated`); the dialog explains a non-zero
  count ("N messages were recorded before <type> was truncated on <date> and are not restored").
- **Entity-type delete** writes no watermark: it ends the incarnation. A type created again with the same name is a new
  incarnation, and re-routing older windows deliberately rebuilds its history from the general rows; the dialog says so
  when the type's `created_at` is after the window's start ("<type> was re-created on <date>: re-routing rebuilds its
  rows from the recorded messages").
- Truncations before `complete_from` are covered by the confirmation above.
- A truncate, retention run or erasure between planning and apply is caught by the change check (§11.5 step 4) and the
  chunk is re-planned.

### 11.9 `known_entities`

The job knows exactly which entity rows it deleted and inserted, so it applies **deltas** instead of re-scanning the
lake: no lake read happens for `known_entities`, and nothing touches object storage on the shared monitor.

- Per (type, id): `message_count += inserted − deleted`; `first_seen` / `last_seen` widened by the inserted rows'
  `recorded_at`; the chunk's topic added to `source_topics` when rows were inserted; `last_message_type` set from the
  inserted row with the newest `recorded_at` when that is newer than `last_seen`. Erased ids have no inserted rows and
  are never re-added.
- **Deleting a row:** counts can already be lower than the true row count (a failed ingest upsert, rows older than the
  registry, a rebuild), so a row whose count reaches 0 or below is deleted only after an unpruned `EXISTS (SELECT 1 FROM
  lake.main.entity_<type> WHERE entity_id = ?)` on the job connection, inside the pause, finds no row; otherwise its count
  is set to 1 and the job reports `knownEntitiesApproximate`.
- **Concurrent rebuilds:** `rebuild-known-entities` records its start and end in `known_entities_rebuilds (started_at,
  finished_at)`. The job reads it before and after each chunk's deltas; a rebuild that overlapped the chunk sets
  `knownEntitiesApproximate` (its counts may include or miss the chunk).
- The deltas are written inside the same pause as the chunk (§11.5 step 4), when no batch of the affected types is in
  flight anywhere (the in-flight counters include each batch's `known_entities` upsert), so ingest's own incremental
  upserts can't interleave and counts stay exact relative to the table's state before the chunk.
- Bounds that would only shrink (an id that lost rows keeps its old `first_seen`/`last_seen`, a topic it no longer has
  rows from stays in `source_topics`, and `last_message_type` isn't lowered) are left as they are: they can be wider than
  the rows. The job reports `knownEntitiesApproximate: true` when any such id exists, and a failed delta write sets
  `knownEntitiesStale: true`; both offer "Rebuild known entities" (`POST /v1/cassettes/entities/rebuild-known-entities`).

### 11.10 Where it runs

- **Placement:** on a node with the `compaction` role (CLAUDE.md, Compaction → Placement). `POST` stores the job as
  `PENDING` in `reroute_jobs` (a shared table, §19, so every node reads it); compaction-role nodes poll for pending jobs every
  5 s and claim one with a conditional update (`SET status = 'WAITING_CONFIG', node = ?, lease_until = ? WHERE id = ?
  AND status = 'PENDING'`). `POST` answers `503` when `CompactionNodeAvailability.available()` is false. Cancel and status
  work from any node through the row, so no request forwarding is needed.
- **Connections:** never the shared monitor for lake work. The job has its own `DuckDBConnection#duplicate()`
  (`rerouteDuckDbConnection` in `DuckDBConfig`, `http_timeout=30`, synchronized on itself) for planning, computing,
  reading the ledger and acknowledgements, and applying. The shared connection is used only for short config-table
  writes to the process's config database (`known_entities` deltas), inside `synchronized(duckDB)`. The coordination
  tables (`reroute_jobs`, `recording_pauses`, `recording_pause_acks`, …) are written and read in the shared store the
  follow-up spec defines (§19), on connections it names, never on the shared monitor.
- **Runner fencing:** the runner renews `reroute_jobs.lease_until` (now + 60 s) every 15 s with a conditional update
  (`WHERE id = ? AND node = <self> AND status IN (running states)`), and repeats that check immediately before each
  chunk's pause. If the update changes no row (another node marked the job `INTERRUPTED` after a missed heartbeat, and
  maybe resumed it elsewhere), the runner stops without applying; the locks keep two applies apart meanwhile.
- **Exclusivity:** one active job per topic (`POST` returns `409 ERR_CONFLICT` naming the active job; a claim that finds
  another active job for the topic fails its own job), at most `joxette.reroute.max-concurrent` (default 1) per node.
  Compaction is not blocked for the job's duration: locks are held per chunk only.
- **Tables:** the job never creates tables. Entity tables are created when the type is registered
  (`SchemaManager.createEntityTable` from `EntityController`); a routed type without a table fails the job
  (`error.reason = "missing-table"`).
- **After the last chunk** the job asks the compaction singleton for a threshold-style run on its targets (the routed
  types and `general:<topic>`, the target names `SingletonThresholdCompactionTrigger` uses; not the REST endpoint, which
  only takes bare types or `general`) to merge the small files its inserts created; a busy singleton is fine, the
  file-count monitor catches up.

### 11.11 Pinning the rules; every node must have applied them

At claim time, the job copies from the router snapshot the topic's rules it will apply: its mode, its `TopicIndexPlan`
(entity rules with matcher ids, fields, schema, stamp), its tagging rules, and the routed types' bucket counts, into
`reroute_jobs.pinned` (JSON), plus their `version`s (§5.6). The mode is pinned because a `both` → `entity_only` change
keeps the stamp but changes where source messages come from. Before each chunk the job compares the pin with the live
snapshot:

- equal: continue;
- different (someone saved again, or changed the mode): the job stops as `SUPERSEDED` after the current chunk; chunks
  done stay consistent with the rules they used, and the UI offers "Re-route again with the current rules" for the rest
  of the window.

`POST` accepts the versions the UI saved (`expected: {matchersVersions, rulesVersion, fieldsVersion}`); a mismatch at
`POST` is `412 ERR_PRECONDITION_FAILED`, so "Save, then re-route" can't start a job on someone else's newer rules
without the user seeing them. `to` is capped at the claim time: later messages are routed by the saved rules at ingest.

**Applied-rules reports (decision, §18).** Peers reload on the config change event (`EntityConfigWatcher`), but a node
can lag, and batches routed before its reload may still be in flight. So each node reports, per topic, the rules
versions it has applied, and the job waits for all of them before its first chunk:

- **What a node reports:** a topic's new versions only once its router has reloaded **and** no batch of that topic
  routed with an older snapshot generation is in flight (the per-(topic, generation) counters of §11.5 step 3, which
  cover batches from `router.snapshot()` to commit or drop, including those blocked in `writeChannel.submit`).
- **Where:** the shared table `node_rule_reports (node VARCHAR, topic VARCHAR, versions JSON, sink_state VARCHAR,
  updated_at TIMESTAMPTZ, PRIMARY KEY (node, topic))` (§19), written right after such a change, after every sink state
  change (`HEALTHY` / `DEGRADED` / `FAILED`, used by `WAITING_SINK`, §11.5) and refreshed with each heartbeat. The same
  table serves both clustering modes.
- **Live nodes:** catalog mode, the `joxette_instances` rows with a live heartbeat; `pekko-management` mode, the cluster's
  `Up` members. A single-node deployment waits only for itself.
- **Waiting:** after the claim the job is `WAITING_CONFIG` until every live node reports the pinned versions for the
  topic, polling every 2 s, for at most `joxette.reroute.config-sync-timeout` (default 2 min). Past that it fails as
  `FAILED` with `error.reason = "config-not-applied"` and the lagging nodes named. A node that stops being live stops
  counting.
- With that, every row appended to the window after the job's plan was routed with the pinned rules, which is what lets
  the change check of §11.5 ignore appends.
- **Delivery:** this can land late in P3, but P3 is not GA without it. Until it lands, P3 builds use an interim fixed
  delay (`joxette.reroute.start-delay`, 30 s) and say so in the job's status.

### 11.12 API and lifecycle

All under `/v1`, writes need `X-API-Key` (§5.7):

| Method | Path | Description |
|---|---|---|
| `POST` | `/reroute-jobs` | Body `{topic, from, to, scope: ["index", "messageTypes"], sourceTypes?, expected?, confirmPreLedgerErasures?}` → `202` with the job. `400`: window invalid, longer than `joxette.reroute.max-window` (default 31 days) or above `max-window-messages`; topic unknown; `index` on a topic with neither entity rules nor indexed fields; more than `max-paused-topics` affected topics; `sourceTypes` on a topic that isn't `entity_only`; a window starting before the ledger's `complete_from` without `confirmPreLedgerErasures: true`. `409`: an active job for the topic, no erasure-ledger key configured, or a ledger key id no configured key provides (§11.7). `412`: stale `expected`. `503`: no compaction node. |
| `GET` | `/reroute-jobs?topic=&limit=` | Jobs newest first (default 20). |
| `GET` | `/reroute-jobs/{id}` | The job (below). |
| `DELETE` | `/reroute-jobs/{id}` | Cancel: sets `cancel_requested`; status `CANCELLING` until the current chunk (and its `known_entities` deltas) has ended, then `CANCELLED`. A running apply is never interrupted (§11.5). `PENDING` and `WAITING_CONFIG` jobs are cancelled at once. Terminal jobs: `409`. |
| `POST` | `/reroute-jobs/{id}/resume` | `INTERRUPTED` → `PENDING`, continuing at the first unfinished chunk; `409` if the pinned rules are no longer current (start a new job instead). |

Job representation: `{id (UUID string), topic, from, to, scope, sourceTypes, status, node, createdAt, startedAt,
finishedAt, pinned: {stamp, versions, mode}, progress: {chunksDone, messagesTotal, messagesDone, currentChunk: {from,
to}, etaSeconds}, counts: {messagesRead, entityRowsDeleted, entityRowsInserted, entityRowsUpdated, idsChanged,
generalRowsUpdated, messageTypesChanged, metadataNulled, skippedErased, skippedExpired, skippedTruncated,
keptUnmatched, noSource, conflictRetries, replans, pauses, pauseFailures, pausedMillis}, knownEntitiesApproximate,
knownEntitiesStale, confirmPreLedgerErasures, error: {reason, message, nodes?}}`. Chunks are sized adaptively, so
progress counts messages, not chunks.

`status` ∈ `PENDING`, `WAITING_CONFIG`, `RUNNING`, `WAITING_LOCK`, `WAITING_SINK`, `CANCELLING`, `CANCELLED`,
`SUCCEEDED`, `FAILED`, `SUPERSEDED`, `INTERRUPTED`. Transitions: `PENDING` → `WAITING_CONFIG` (claim) → `RUNNING` ⇄
`WAITING_LOCK` / `WAITING_SINK` →
`SUCCEEDED` | `FAILED` | `SUPERSEDED`; any non-terminal state → `CANCELLING` → `CANCELLED` (or straight to `CANCELLED`
from `PENDING`/`WAITING_CONFIG`); a running state → `INTERRUPTED` when the runner's lease lapses (any node may mark it,
§11.10) or its node restarts. Resuming is explicit, so an operator sees an interrupted rewrite instead of having it
restart behind their back.

`reroute_jobs` (shared table, §19): the columns above plus `pinned JSON`, `progress JSON`,
`cancel_requested BOOLEAN`, `lease_until TIMESTAMPTZ`. It is also the audit history (what window, which rules, what
changed). A daily cleanup on compaction-role nodes deletes terminal jobs older than 90 days, and expired
`recording_pauses`, `recording_pause_acks` and `node_rule_reports` rows of nodes that are no longer live.

### 11.13 Observability

- Meters (no ids, offsets or job ids as tags): counter `joxette.reroute.rows{topic, outcome}` with `outcome` ∈
  `inserted`, `deleted`, `updated`, `general_updated`, `skipped_erased`, `skipped_expired`, `skipped_truncated`,
  `kept_unmatched`; timer `joxette.reroute.chunk{topic}`; timer `joxette.reroute.pause{topic, phase=ack|apply}`; counter
  `joxette.reroute.pause_failures{topic}`;
  counter `joxette.reroute.conflicts{topic}`; gauge `joxette.reroute.active` (retained in
  `JoxetteMetrics.retainedGaugeState`). Recorders count gate waits in `joxette.recording.maintenance_pause{topic}`.
- Telemetry: one root span `joxette.reroute` per job with `joxette.maintenance=true` and attributes mirroring the job
  row's counts; chunk work and pauses as span events. Cross-thread work carries the `Observation` like other maintenance
  runs.
- Logs: INFO at start (topic, window, scope, pinned stamp), every 10 chunks, and at the end with counts; WARN on
  `INTERRUPTED`, `SUPERSEDED`, a pause that hit `pause-max`, an apply that outlived `apply-end-wait`,
  `knownEntitiesStale`.

### 11.14 UI

- **Dialog** "Re-route a window" (from the editors' header and the save summary): From / To (prefilled), scope
  checkboxes (only those the topic supports; `index` labelled "Entity ids and metadata index", `messageTypes` "Message
  types"), for `entity_only` topics an optional "Also read rows from" type list (`sourceTypes`), the explanation from the
  canvas ("Re-extracts entities and message types for recorded messages in the range with today's rules, rewriting the
  affected files (compaction-sized work, runs on the compaction node)"), the sentence "While the job runs, recording of
  <topic> and N other topics feeding the same entity types pauses for up to 2 s at a time, at most every 10 s", the
  duration estimate from §11.5 ("about 7 h for 10 M messages"), the
  `entity_only` note when it applies, the pre-ledger warning and checkbox when the window starts before `complete_from`
  (§11.7), and an **estimate**: a preview with `spread: "even"` and `compare: true` of the chosen window with the stored
  rules, giving "about 1.7 % of 718,204 messages would change" (extrapolated from the sample, labelled as such). For an
  `index` job started from the indexed-fields editor on a topic with entity rules, the estimate also shows the id-change
  line and the dialog says ids are re-routed too. Start sends `POST /reroute-jobs` with `expected`.
- **Progress panel** (canvas `Tagging.dc.html`) wherever the topic shows (topic Settings view, the three editors): status
  badge, "412,880 of 718,204 messages", a progress bar (`role="progressbar"` with `aria-valuenow`), "1,204 messages got a
  different fixture id · 0 errors · about 6 min left", the `WAITING_CONFIG` / `WAITING_LOCK` / `WAITING_SINK` reason, "recording paused
  37 times, 41 s in total", and Cancel job. Polls `GET /reroute-jobs/{id}` every 2 s while not terminal (TanStack Query
  `refetchInterval`), then shows the summary, any `knownEntitiesApproximate` / `knownEntitiesStale` action, and Resume
  for `INTERRUPTED`.
- **History**: the topic Settings view lists the topic's last 20 jobs.
- The editors hide "Re-route a window…" when `GET /v1/reroute-jobs` is `404` (an older server).

### 11.15 Relation to the index spec's backfill sketch

Index spec §12 sketched a metadata-only backfill that must not stamp old rows with today's entity rules unless those
rules equal the ones the rows were recorded with. The re-route job doesn't have that problem: it rewrites the entity rows
to today's rules in the same transaction, so `metadata.entities` again equals the entity rows. It supersedes that sketch
for any window it processes.

## 12. `matcher:<type>` in the stream timeline (P4)

Index spec §14 q9 left the UI wiring of the existing dimension to this work. It is a small phase of its own, because it
is useful only with index reads on (default off):

- `parseDimension` / `parseFilterKey` (`ui/src/components/stream/streamUrlState.ts`) accept `matcher:<type>` with the
  `ENTITY_DIMENSION_TYPE` pattern, and filter values that are decimal ids or `(none)` (the server's rule); `LaneDimension`
  gains the template type.
- The dimension picker offers "Matcher · <type>" for every routed entity type (`/timeline/fields` `entityTypes`) on
  topics sources only, and only when `/config/runtime` reports `joxette.index.enabled` and `read-enabled`; otherwise it is
  absent (a saved URL with it still loads: every event shows `(none)`, as the server answers).
- Lane captions, legend entries, chips and the side panel show `label` from `GET /v1/timeline/matchers?topics=…&type=…`
  (cached per source and type, refreshed with the timeline's other suggestion queries); values stay ids, so URLs survive
  renames and reorders. Unknown ids show as `#?<id>`.
- The editors' hits & misses lanes link "Open in timeline by matcher" (`lanesBy=matcher:<type>`) only when reads are on.
  The link lives in the P1 editors but is added in P4 (it needs the parser change above); P1 shows no link.

**Status: built (2026-12-11).** Differences from the text above, all small:

- The link sits under the hits & misses lanes of the entity matcher editor (not under "By entity"), and goes to
  `/timeline?p0.src=topics:<topic>&p0.lanes=matcher:<type>` (the timeline's own URL params). It reads the switches from
  `GET /config/runtime` (`deployment.index.enabled` and `readEnabled`, already exposed; no server change).
- Until a type's `/timeline/matchers` answer arrives, ids show as they are (no `#?<id>` flash); once it has answered,
  or failed, an id it does not list shows `#?<id>`. Labels are cached for 60 s per source and type, like
  `/timeline/fields`, and refetch on window focus.
- The side panel adds a "Matcher · <type>" row to the Message tab when lanes or colour are a matcher dimension; the
  trace of an entity-backed event is always laned by topic (an entity source answers `matcher:` with 400).
- Value suggestions for a matcher chip or pin list the label with the id as the value.

## 13. Accessibility

- The rule list is a `role="list"`; each row is focusable, with a drag handle button labelled "Reorder matcher 2,
  marketSet" and the Alt+↑/↓ shortcut; moves are announced in a polite live region (§5.3). Edit and Delete are buttons
  with names that include the rule's label.
- Canvas lanes are `aria-hidden`; the coverage table and the messages table carry the same information and are the
  keyboard and screen-reader path. Colour is never the only cue: misses are hollow, conflicts outlined, and both are
  also columns.
- "Use as matcher" buttons in the message viewer are real buttons in tab order, revealed on focus, not only on hover.
- Dialogs (save summary, conflict, re-route) use `ModalDialog` (focus trap, Escape, return focus). The progress bar
  announces status changes (running → waiting for lock → done) once each, not every poll.
- Accessibility tests follow the existing `*.a11y.test.tsx` (RTL role and name queries, keyboard paths); the UI has
  no axe dependency and this work doesn't add one.

## 14. Empty and error states

| Situation | Shown |
|---|---|
| No matchers yet | Empty list: "No matchers: <type> ids can't be extracted from this topic. Pick a field in a message or accept a suggestion." The preview still runs (everything uncovered) so suggestions appear. |
| Nothing recorded / empty window | "Nothing recorded in this window" with a link to widen it; suggestions empty. |
| Topic in `general` mode (entity editor) | Banner of §8. |
| `entity_only` topic | Note on the sample line (§7.2) and in the re-route dialog (§11.3, §11.14). |
| `indexEnabled: false` | Info line: "The metadata index is off: matchers still route entity rows; indexed fields are not written." |
| `currentPlanUsable: false` | Warning: "This node records the topic without metadata: its index plan failed to build or register. Routing is unaffected." |
| Preview `400` | Rows marked (§5.4); last good preview dimmed "Preview of an earlier draft". |
| Preview `503` (timeout, pool busy) | Last result kept and marked stale; "The preview timed out" with Retry, and for windows "try a shorter window". |
| Sample expired (`410 ERR_SAMPLE_EXPIRED`) | Silent re-sample. |
| `401` | Read-only mode (§5.7). |
| Save `400` / `409` | Rows marked; nothing saved. |
| Save `412` | Conflict dialog (§5.6). |
| Fields save `503` `reason: "stamp-not-registered"` | "Saved; recorded without metadata until the next reload" (§5.5). |
| Any other save `503` | "Not saved: the service is unavailable", draft kept, Retry. |
| Re-route `503` | "No compaction node is available to run the job." |
| Re-route `409` (ledger key unset or missing, rolling upgrade) | The reason in words, with the property to set. |
| Re-route `WAITING_CONFIG` too long / `config-not-applied` | "Waiting for <node> to apply the saved rules" / the failed nodes, with Re-route again. |
| Re-route `INTERRUPTED` / `SUPERSEDED` / `FAILED` | Panel with the reason, counts so far and Resume / Re-route again. |

## 15. API changes at a glance

| Phase | Change |
|---|---|
| P1 | `POST /topics/{topic}/index/preview`: `newest` without a window, one row per position, `spread=even`, `windowTotal` (rows), `sampleId` (`410 ERR_SAMPLE_EXPIRED`, bound to topic/source/spec, compare cached with it), `winners`, `compare`, `suggest {type}`, entity-table sampling for `entity_only` (`sampledFrom`, `storedIn`), `X-Joxette-Preview-Session` (cancels evaluation, shares in-flight sampling), indexed error `field` names. `StreamQueryExecutor` deadline + cancel token. Generic `reason` problem extension. |
| P1 | `GET /entities/{type}/sources/{topic}/matchers` (new, `{version, matchers}` + `ETag`); `matchersVersion` in `GET /entities/{type}/sources`; `fieldsVersion` in `GET /topics/{topic}/index`; `If-Match` on `PUT …/matchers` and `PUT …/index/fields`, checked and applied in one transaction; version in every write body and `ETag`; `412 ERR_PRECONDITION_FAILED`; fields `503` `reason: "stamp-not-registered"`; CORS `PATCH` + `exposedHeaders("ETag")`. |
| P1 | Deletion ledger: GDPR delete writes `entity_erasures` first (HMAC digests with key ids; `joxette.security.erasure-ledger-key` / `-previous-keys`, derived fallback key with WARN); entity truncate writes `entity_truncations` after its delete (per incarnation); `entity_erasure_ledger_info` (`installed_at`); the node's own `node_capabilities` row; `known_entities_rebuilds`; `/health` `erasureLedger.unknownKeyIds`. All in the process's config database: the guarantee is single-process until §19. |
| P2 | Tagging rules model (§9.1): `GET/PUT/POST/PATCH/DELETE /topics/{topic}/matchers[/{id}]` with ids, ordinals, `labelFrom` (`literal` / `value` / `firstKey`), `version`/`ETag`/`If-Match`; deprecated label paths for one release; the rolling-upgrade rule as a release note (the enforced `409` gate is blocked on §19). Preview: `messageTypes`, `typeHits`, per-message `messageType`, `fieldIssues`, `suggest {kind: "messageType"}`. |
| P3 (blocked on §19) | `/reroute-jobs` (§11.12) with `scope` `index` / `messageTypes`, `sourceTypes`, `expected`, `confirmPreLedgerErasures`; `reroute_jobs` table with runner lease; `recording_pauses`, `recording_pause_acks`, `node_rule_reports`; per-(node, topic) `PauseGate` with atomic enter, the lease poller on `pauseLeaseDuckDbConnection`, `WriteBatch.routingGeneration` and per-(topic, generation) in-flight counters decremented in `finally`; `WAITING_SINK`; `complete_from`; `rerouteDuckDbConnection`; `joxette.reroute.*` properties (`chunk-messages`, `lock-wait`, `apply-end-wait`, `pause-max`, `pause-ack-max`, `pause-notice`, `pause-poll`, `max-pause-failures`, `max-paused-topics`, `temp-max`, `pause-min-gap`, `max-chunk-attempts`, `max-concurrent`, `max-window`, `max-window-messages`, `config-sync-timeout`, interim `start-delay`), shown in `/config/runtime`; compare `erased`. |
| P4 | UI only. |

Every change is documented in `docs/openapi.json` (regenerated, additions only except the deprecations),
`docs/metadata-index.md` (preview, versions, ledger, the fifth scrub path, `written_from` as a flag, re-route),
`docs/error-handling.md` (`ERR_PRECONDITION_FAILED`, `ERR_SAMPLE_EXPIRED`, `reason`) and the CLAUDE.md REST tables.

## 16. Testing

**UI units (Vitest):**

- `ruleDraft` reducer: add/insert/edit/delete/move, dirty after edit-and-revert (not dirty), undo of a delete keeps the
  id, re-add without id; `toEntries` per kind (ids kept, Name omitted when empty); session restore with a stale base.
  Parameterized tables (`it.each`) rather than repeated cases.
- Path → expression: `SEGMENT` keys, bracket escaping, arrays, depth > 6 refused for fields; `$.value.` stripping and
  envelope removal for the field suggestions endpoint; type and name proposal from a picked value; peeked base64 values
  (UTF-8 decoded, binary refused).
- Preview request builder per mode (Latest 500 without a window); latest-wins with fake timers (debounce, abort, stale
  response dropped, `sampleId` reuse, `410` re-sample, `409 superseded` ignored); aggregation of hits/misses lanes,
  coverage rows, by-entity lanes (top 20, "+N more", "No id"), compare totals; save-summary lines including truncated,
  compare-skipped and rename-only variants; the fields `503` with and without `stamp-not-registered`.
- Components (RTL, role queries): keyboard reorder and its announcement, inline edit Enter/Escape, conflict dialog
  actions, read-only `401` mode, re-route dialog (pre-ledger checkbox gates Start, pause sentence), progress panel polling
  stop on terminal status.

**UI e2e (Playwright, mocked API, port 5179, `ui/e2e/matcher-editor.e2e.ts`):** open from the entity page; pick
`$.coverage.fixtureId` in the message viewer → row added → preview re-requested with `sampleId` → counts update; accept
and dismiss a suggestion; drag reorder and Alt+↓; Save → summary dialog → PUT body (ids, order) and `If-Match`; `412` →
Keep mine; tagging editor with `labelFrom: value` and `firstKey`; fields editor with a locked type and a `warnings[]`
block; re-route dialog → `WAITING_CONFIG` → progress → cancel (`CANCELLING` → `CANCELLED`). Never the dev server on 5173
or a running Joxette.

**Backend:**

- Preview: `newest` without a window is a top-N (no whole-topic scan: assert the plan reads at most the newest row
  groups); one row per position in both spreads (newest-recorded copy kept, top-up when duplicates leave it short);
  `spread=even` picks every k-th row exactly, keeps one copy per position and thins evenly at the byte cap; `windowTotal`
  counts rows; `sampleId` reuse, binding to topic/source/spec, eviction and `410`, compare computed once per sample;
  `winners` for id-less matchers; compare with copies stored under different ids, erased and quarantined positions, and
  its timeout fallback; suggestions thresholds and ranking, including discriminator purity and entropy (parameterized);
  entity-table sampling for `entity_only`; supersede cancels evaluation but shares an in-flight sample of the same spec;
  the executor's shared deadline and cancel token; error `field` names and `reason`s.
- Versions: golden vectors for the canonical JSON of each kind; version order- and name-sensitive; `If-Match` match /
  mismatch / absent on every `PUT`; two concurrent conditional `PUT`s on two connections (simulated nodes) → exactly one
  succeeds.
- Tagging migration (P2): a pre-migration table keeps its evaluation order and labels; the `label_from` / `message_type`
  CHECK; duplicate rule (same source, expression, `labelFrom`); `labelFrom: value` label rules (length, charset → falls
  through); `labelFrom: firstKey` (parameterized: object, empty object, array, scalar, invalid JSON, duplicate key
  anywhere, key failing the charset → no label and the next rule runs; key order as recorded). (The rolling-upgrade `409`
  is blocked on §19 with the gate it tests.)
- Deletion ledger: digests stable across restarts; current, previous and `derived` keys all checked, looked up by digest;
  a ledger `key_id` no configured key provides is reported (WARN, `/health`) and blocks re-route jobs but not erasures or
  startup; erasures still succeed with no key (WARN); secrets absent from `/config/runtime`, logs and `/health`;
  (P3) `complete_from` set only once every live node has the capability (a simulated old node keeps it unset); truncate
  writes `entity_truncations` (type delete writes none, §11.8); `POST /reroute-jobs` refuses without a key and refuses a window before
  `complete_from` without the confirmation flag.
- Re-route job on a real DuckLake (local `DATA_PATH`; inlining both on and off so inlined and Parquet rows are covered),
  written through the recorder's path:
  - **Exactness:** record a corpus with rules A, save rules B, re-route the whole window; then every entity table, every
    general row's `message_type` and `metadata`, and `known_entities` counts equal a second lake that recorded the same
    corpus with rules B from the start (per position; `recorded_at` excepted where the job keeps the original by design).
    The corpus avoids the known stored-text differences (§7.9): no null header values under header-sourced fields, keys
    without `\xHH` sequences, header ids that are valid UTF-8; a separate parameterized test pins the job's behaviour on
    each of those cases against the stored text.
  - **Index equals decode:** after the job, `MetadataIndexReadExactnessTest`'s comparison (density, values, events with
    `read-enabled` true vs false) holds on the re-routed window, including windows mixing pre-index rows, index-off jobs
    (`metadata` nulled) and index-on jobs, and a fields-only `index` job on a `general` topic.
  - **Erasure:** erase an id, re-route → no row of it anywhere, general metadata NULL at its positions; the race in both
    orders (hooks between plan and apply, and an erasure answered `409` while the job holds the locks, then repeated)
    never leaves a row of the erased id; **the apply outliving the job's wait** (a hook blocks the apply transaction past
    `apply-end-wait`): the locks stay held until it ends, an erasure meanwhile gets `409`, and the released locks follow
    the transaction's end.
  - **Retention and truncation:** rows older than the entity cutoff or the truncation watermark are neither inserted nor
    brought back; a truncate between plan and apply triggers a re-plan; `recorded_at` kept (oldest replaced copy).
  - **`entity_only`:** re-attribution between routed types and from an extra `sourceTypes` type (left unchanged);
    `keptUnmatched` rows untouched; inserted rows' `recorded_at` and metadata.
  - **`messageTypes` scope:** only rows equal to the pinned winner with an unnamed winner are relabelled.
  - **`known_entities`:** deltas equal a rebuild for counts; `knownEntitiesApproximate` when bounds would shrink.
  - **Idempotence and resume:** a second run of the same job writes nothing; kill after chunk k, resume, result equals an
    uninterrupted run; cancel during an apply lets it finish (or roll back on the budget) before `CANCELLED`.
  - **Pauses:** a concurrent appender on the topic and on a sibling topic of a routed type, on two simulated nodes: each
    chunk applies inside a pause, acknowledgements wait for in-flight batches including one blocked in
    `writeChannel.submit`, no pause exceeds `pause-max`, gaps respect `pause-min-gap`, results still exact; a chunk that
    overruns the budget is cancelled, rolled back, halved; the job's node killed during a pause → recorders resume within
    `pause-max` + 1 s on their own clocks; a recorder that never acknowledges → the chunk is retried after the gap;
    commit conflicts from an uncovered appender take the backstop path.
  - **Fencing:** a runner whose lease was taken over stops before its next apply.
  - **Lease delivery and gates:** leases announced with `starts_at` reach every node by polling within `pause-poll` in
    `catalog` mode (no event bus) and by event plus poll in `pekko-management` mode; a batch racing `close()` either
    passes before the acknowledgement or waits (no batch passes after it); all partition recorders of a topic share the
    gate; a recorder created during a lease starts closed; the in-flight counter returns to 0 when a write or the
    `known_entities` upsert throws.
  - **Liveness:** a DEGRADED sink on one node keeps the job `WAITING_SINK` without pausing; acknowledgements missing
    `pause-ack-max` end the pause without an apply and, after `max-pause-failures`, the job is `INTERRUPTED` naming the
    node; more than `max-paused-topics` affected topics → `400` / `INTERRUPTED`.
  - **Change check:** on the pinned DuckLake build, a probe asserts which snapshot change kinds a delete, an update, an
    inlined delete, a merge and an inlined-data flush produce; only deletes and updates trigger a re-plan, which covers
    all remaining chunks in one pass; an expired plan snapshot triggers one too; a resume re-plans.
  - **`known_entities` safety:** a delta reaching 0 while an entity row remains (simulated failed upsert) keeps the row
    with count 1 and flags approximate; a rebuild overlapping a chunk flags approximate.
  - **Truncation:** the watermark is written only after a successful truncate (a failure in between answers `503` and
    the repeat writes it); a re-created type is a new incarnation and is rebuilt from the general rows.
  - **`messageTypes` with no rules** clears stored types.
  - **Supersede and `412`:** rules or mode changed mid-job → `SUPERSEDED` after the chunk; stale `expected` → `412`.
  - **Config sync:** a node that hasn't reported the pinned versions, or still has a batch of an older generation in
    flight (including one not yet submitted to the write channel), keeps the job in `WAITING_CONFIG`; past the timeout it
    fails as `config-not-applied` naming the node; a node that stops being live stops counting. Both clustering modes.
  - Performance guard (not a CI gate): a 7-day, 1M-message window, wall time, bytes rewritten, pause count and total
    paused time, with the index on and off.
  - **Go / no-go load test (gates P3's defaults, §11.5):** S3 storage with a Quack and a PostgreSQL catalog, a loaded
    write channel (other topics at full rate), measuring the acknowledgement phase and the minimal apply against
    `pause-ack-max` and `pause-max`.
- End-to-end (Testcontainers Kafka + service, two service instances in catalog mode): save new matchers while
  recording, re-route the last hour while the topic and a sibling topic keep receiving messages, then verify per position
  as above, that consumer lag stays bounded, and that no recorder degraded.

## 17. Phased delivery

Each phase ships on its own and leaves the product consistent.

| Phase | Contents | Depends on |
|---|---|---|
| **P1** | Entity matcher editor (§4–§8): draft, list with DnD/keyboard, pick/suggest/type, both preview views, compare, save summary without the re-route button; preview extensions, executor API and list versions (§15 P1); `StreamLanes` / `ColourLegend` optional props; `SourceCard` read-only with "Edit matchers"; topic Settings "Entity sources" links; the deletion ledger writes (erasures, truncations), key properties, `node_capabilities`. **Release note:** set `joxette.security.erasure-ledger-key` on every node; the ledger is per process, so its guarantee is complete on single-process deployments and best-effort per node in clusters until §19; finish the rolling upgrade promptly (erasures served by older nodes during it are not recorded); repeat erasure requests made before or during it. Relies only on what works today. | Release C of the index (as built) |
| **P2** | Tagging rules model and editor (§9) with its migration, CHECK, the `tagging-rules-v2` capability row and rolling-upgrade / downgrade release note (the enforced gate is blocked on §19); indexed fields editor (§10); preview `messageTypes` / `fieldIssues` / discriminator suggestions; playground retired (§3.3). Relies only on what works today (the cluster-wide capability gate is left to §19). | P1 components |
| **P3 (blocked)** | Re-route job (§11) and its UI: planning, pauses with the recorder gate and in-flight generation accounting, lock lifetime, deltas, fencing; "Save, then re-route…" and "Save, then re-index…" in all editors; compare `erased`. The applied-rules reports and config wait (§11.11) may land late in P3 (interim fixed delay) but are required before P3 GA. | The spec "shared coordination state for clusters" and its implementation (§19); P1 (ledger, versions); P2 for the `messageTypes` scope (a P3 before P2 offers `index` only); the go/no-go load test for its defaults |
| **P4** | `matcher:<type>` timeline wiring (§12), including the editors' "Open in timeline by matcher" link. | P1 editors (for the link); the server already has the dimension |

## 18. Settled decisions and open questions

Settled after review (2026-12-09 and 2026-12-10):

1. **Deletions before the ledger:** P3 refuses windows starting before the ledger's `complete_from` unless the request
   carries `confirmPreLedgerErasures: true` (dialog warning + checkbox), plus a release note (§11.7). An explicit,
   recorded acknowledgement beats a note nobody reads; `complete_from` (not `installed_at`) also covers erasures served by
   older nodes during the rolling upgrade, and the same time covers truncations.
2. **Ledger digest:** HMAC-SHA-256 with a deployment key, rows carrying a `key_id`, all known keys checked, and a fixed
   derived key with a WARN when none is set, so erasures are never blocked; re-route jobs require a configured key
   (§11.7). Digests must be stable and not brute-forceable.
3. **Preview and the API key:** the preview keeps requiring `X-API-Key` (§5.7). It is costly and shows message content;
   no exemption is worth a new rate limiter.
4. **First object key:** tagging rules get `labelFrom: firstKey` with exact semantics (§9.1). The canvas's polymorphic
   topics need it, and Jayway can't express it.
5. **Entity-row lookup:** the job stays exact, with no `recorded_at` slack (§11.4); the lookup runs once per type per
   job to bound its cost. Correctness outranks the scan cost.
6. **Stragglers:** nodes report the rules they have applied, counting batches from routing to commit, and the job waits
   for every live node, bounded, then fails clearly (§11.11). Required before P3 GA, because a fixed delay can't prove the
   rules are applied everywhere.
7. **Per-type re-route:** none. Processing every routed type keeps `metadata.entities` consistent, and one mode is
   simpler.
8. **Duplicate copies in the preview:** the sample keeps one row per position, the newest recorded copy (§7.2), so counts
   are per message. `newest` reads a top-N with top-ups and `even` dedups only kept rows, so neither scans the whole
   window; `windowTotal` counts rows.
9. **Progress on busy topics:** each chunk is applied during a brief cluster-wide pause of the topic and every sibling
   topic feeding the routed types (leases, acknowledgements after in-flight batches drain, `pause-max` 2 s, gap ≥ 5×),
   with the commit-conflict retry as a backstop (§11.5). DuckLake's append/delete conflicts make anything else unable to
   progress in a cluster; the pause bounds lag and needs no remote drain.
10. **Lock lifetime:** locks are released only once a started apply has ended (`releaseLater`), and a user cancel never
    interrupts a running apply (§11.5). The erasure proof depends on it.
11. **`known_entities`:** maintained by deltas written inside the pause, never by lake scans on the shared connection
    (§11.9); a row is deleted only when no entity row remains.
12. **Split by shared state:** P1 and P2 rely only on what works today; the ledger's guarantee is single-process until
    the shared-state work lands and best-effort per node in clusters. P3, node rule reports, pause leases,
    `complete_from` and the cluster-wide tagging gate are blocked on the spec "shared coordination state for clusters"
    (§19). Today's config database is per process in multi-node deployments, so no cross-node design can be trusted
    before that.
13. **Lease delivery:** nodes poll `recording_pauses` every 100–250 ms (default 200 ms) on a `duplicate()` connection,
    leases start `pause-notice` in the future, and `pekko-management` mode adds a cluster event (§11.5). `ConfigEventBus`
    is process-local in `catalog` mode and the reconcile poll is 30 s.
14. **Pause set cap:** at most `max-paused-topics` (default 20) affected topics per pause (§11.5).
15. **Without the API key the editor locks:** a `401`/`403` shows the stored list read-only, with Save and the preview
    disabled (§5.7). Keeping the draft editable was dropped: a draft that can be neither previewed nor saved is of little
    use, and there is no permission model behind it, only one optional shared key the UI cannot send.

Open questions:

1. **Key loss.** If a ledger key is lost, the rows written under it can no longer be checked and re-route jobs stay
   refused. Is an explicit operator override (`joxette.security.erasure-ledger-abandoned-keys`, accepting that those
   erasures are no longer honoured by re-route) needed, or is "restore the key" the only path?
2. **Report volume.** `node_rule_reports` holds one row per (node, topic), refreshed with every heartbeat. With hundreds
   of topics, should nodes refresh only a digest of their map per heartbeat and rewrite rows only when it changes? (For
   the shared-state spec.)

## 19. Depends on: shared coordination state for clusters

The follow-up spec "shared coordination state for clusters" must make the tables below readable and writable by every
node, with transactional semantics across nodes, before P3 (and the cluster-wide parts of P1/P2) can be planned. Today
every one of them lives in the **`main` schema of the process's config database**: with the embedded catalog, the
DuckDB database file that also holds the DuckLake catalog (one process); with Quack or PostgreSQL, `./data/joxette.db`,
local to each process (Background). The `lake.*` tables are already shared through the DuckLake catalog.

| Table | Exists today? | Today's location | Used by | Must be shared for |
|---|---|---|---|---|
| `entity_erasures` | new (P1) | `main`, process config DB | GDPR delete, preview `erased`, job | the ledger guarantee in clusters (§11.7) |
| `entity_erasure_ledger_info` | new (P1) | `main`, process config DB | `complete_from` | P3 (§11.7) |
| `node_capabilities` | new (P1) | `main`, process config DB | `complete_from`, the tagging gate | P3, cluster-wide P2 gate (§9.1) |
| `entity_truncations` | new (P1) | `main`, process config DB | truncate, job | P3 (§11.8) |
| `known_entities_rebuilds` | new (P1) | `main`, process config DB | rebuild, job | P3 (§11.9) |
| `reroute_jobs` | new (P3) | — | job API, claim, runner lease | P3 (§11.10, §11.12) |
| `recording_pauses` | new (P3) | — | job, every node's lease poller | P3 (§11.5) |
| `recording_pause_acks` | new (P3) | — | every node, job | P3 (§11.5) |
| `node_rule_reports` | new (P3) | — | every node, job | P3 (§11.11) |
| `compaction_locks` | yes | `main`, process config DB | job, GDPR, truncate, retention, compaction | P3's lock-based exclusion and the erasure proof (§11.5, §11.7) |
| `joxette_instances` | yes | `main`, process config DB | live-node set in `catalog` mode | P3 (§11.11) |
| `known_entities` | yes | `main`, process config DB | ingest, job deltas | exact counts across nodes (§11.9) |
| `entity_source_mappings`, `entity_source_matchers`, `entity_type_configs`, `topic_configs` | yes | `main`, process config DB | routing, pinning, pause set | every node routing with the same rules (§11.11) |
| `topic_message_type_matchers` | yes (rebuilt in P2) | `main`, process config DB | tagging | same |
| `topic_indexed_fields`, `metadata_index_stamps` | yes | `main`, process config DB | index plan, stamps | same, and the stamp invariant (§11.6) |

The follow-up spec also has to settle:

- the database and schema the shared tables live in (for example a schema in the remote catalog database attached next
  to `lake`) and which connection each node uses for them (never the shared monitor for the 200 ms lease poll);
- whether the existing config tables move as well (the `docs/clustering-deployment.md` contradiction, Background);
- cross-node atomicity of `If-Match` (§5.6) and of the job claim and runner lease (§11.10).

Until then this spec names, for every new table, the `main` schema of the process's config database as its location in
P1/P2, and the shared schema the follow-up defines for P3.
