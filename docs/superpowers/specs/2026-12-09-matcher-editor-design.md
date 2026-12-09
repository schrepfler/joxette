# Matcher editor with a live preview, and the "re-route a window" job: design

Date: 2026-12-09. Status: design, not implemented.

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

- No change to routing semantics, the stamp (index spec §7) or what ingest writes. Saving behaves as today's
  `PUT …/matchers` / `PUT …/index/fields`.
- The editor preview never reads the metadata index. Index reads ship off (`joxette.index.read-enabled=false`), and the
  preview must be correct whatever the index switches say (§7.8).
- No new timeline syntax. The `matcher:<type>` dimension already exists on the server; its UI wiring is phase P4 (§12).
- No `name` alias for `messageType` in the API (index spec §14 q9): the UI maps "Name" to `messageType` in one place
  (`ui/src/lib/matchers.ts`) and the API stays as released.
- No full-topic backfill, no automatic re-route on save, and no change to GDPR erasure semantics beyond the erasure
  ledger in §11.5.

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
| `from`, `to` | ISO instants | The window for `data=window`, written by the shared `TimeWindowUrlSync`/`TimeWindowBar`, same names as the timeline. |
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
  shows it for picking.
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
| Name | optional (`messageType`), shown as `#<position>` when absent | label: literal (required) or "from the extracted value" (§9.1) | required, `[a-z][a-zA-Z0-9_]{0,62}`, unique case-insensitively |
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
   plus the depth check); field name pattern and case-insensitive uniqueness; caps; exact duplicates (same source and
   expression twice for one list, a `400` on the server: the second can never win) are marked on the second row
   ("never reached: same as #1").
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
query are invalidated. A `503 ERR_UPSTREAM_UNAVAILABLE` from the fields `PUT` means the list was stored but the
topic's stamp couldn't be registered (`docs/metadata-index.md`): the editor treats it as saved, reloads, and shows "Saved;
this node records the topic without metadata until its next reload".

### 5.6 Concurrency: list versions and `If-Match`

`PUT` replaces the whole list, so two people editing at once would silently overwrite each other. P1 adds an
optimistic version to every rule list:

- `version` = the first 16 hex characters of SHA-256 over the canonical JSON of the stored list in order, including
  ids, names, sources, expressions (and types for fields). Unlike the stamp it covers names, because a rename is a
  change someone else would lose.
- **Read:** new `GET /v1/entities/{type}/sources/{topic}/matchers` returns the ordered list with `ETag: "<version>"`;
  `GET /v1/entities/{type}/sources` adds `matchersVersion` per source; `GET /v1/topics/{topic}/matchers` and
  `GET /v1/topics/{topic}/index` add `ETag` / `fieldsVersion`.
- **Write:** the three `PUT`s accept `If-Match: "<version>"`. A mismatch is `412` with a new error code
  `ERR_PRECONDITION_FAILED` (a `JoxetteException` subclass, added to `docs/error-handling.md`) and the extension
  `currentVersion`. Without `If-Match` the `PUT` is unconditional, as today (scripts keep working). Every write response
  (`PUT`, `POST`, `PATCH`, `DELETE`) carries the new `ETag`.
- **UI on 412:** a dialog "These matchers were changed after you opened them" with a side-by-side diff of their list
  and your draft, and three actions: *Load theirs* (discard the draft), *Keep mine* (re-send with the new version;
  draft rules whose `id` no longer exists are sent without one and listed: "#2 was deleted by someone else and will be
  re-created with a new id"), *Review* (close; the draft stays, rebased on their list, with the conflict banner).
- A draft restored from `sessionStorage` whose `baseVersion` differs from the server's shows the same choice on open.

### 5.7 Permissions

`POST`/`PUT`/`PATCH`/`DELETE` need `X-API-Key` when `joxette.security.api-key` is set (`SecurityConfig`); that includes
`POST …/index/preview` and the re-route job. The UI does not hold an API key today (a deployment that sets one fronts the
UI with a proxy that adds it). The editor therefore treats `401 ERR_UNAUTHORIZED` as a mode, not an error toast:
"Changes need an API key on this deployment"; the draft and the list stay usable, Save and the preview are disabled with
that explanation, and the stored list is still shown (GETs are open). The preview keeps requiring the key (settled,
§18): it writes nothing, but it costs up to 10 s on the shared timeline pool and returns per-message results.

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
- Tagging rules get suggestions for *discriminators* instead: candidates present in ≥ 90 % of all messages with 2–50
  distinct values that separate the stored groups (P2 uses the same request flag with `suggest: {kind: "messageType"}`).
  Indexed fields get none from this panel; their author path is the message viewer and autocomplete.

### 6.3 Typing an expression

The expression input is a `StreamCombobox` (ARIA combobox, as in the timeline pickers):

- **Autocomplete** for `source: value` from the field suggestions endpoint `GET /v1/cassettes/topics/{topic}/fields`
  (`cassettesApi.getTopicFields`; for `entity_only` topics `GET /v1/cassettes/entities/{type}/fields`). Its contract:
  value paths come back as `$.value.<path>` and envelope paths (`$.key`, `$.headers`, `$.topic`, `$.partition`,
  `$.offset`, `$.timestamp`) are mixed in. The editor strips the `$.value.` prefix (`$.value.a.b` → `$.a.b`), drops the
  envelope paths (the key is offered as `source: key` instead), and keeps only paths matching the timeline's
  `JSON_PATH`. The service walks at most `MAX_DEPTH` = 4 levels including `value`, so deeper paths are typed or picked
  (§6.1). Indexed fields additionally drop paths deeper than 6 steps.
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
| Latest 500 | `from` = `/timeline/range` `from`, `to` = range `to` + 1 ms, `sample: 500`, `spread: "newest"` | The newest 500 recorded messages. Nothing recorded (`range` null/null): empty state. |
| Timeline window | `from`, `to` from the page's window bar, `sample: 2000`, `spread: "even"` | Evenly spread over the window (§7.2). Default window: the last 24 h clipped to the recorded range. |
| This message | `messages: [{key, value, headers}]` | Handed over from the broker page (§3.3); partition 0, offset 0, current time (server rule). |

Every request of a mode after the first sends `sampleId` instead of `from`/`to`/`sample` (§7.3), plus
`compare: true` and, in the entity editor, `suggest: {type: <type>}`.

### 7.2 Preview endpoint extensions (P1 unless marked)

All additive; an older server ignores the new request members and omits the new response members, and the UI then
hides what depends on them (`windowTotal`, compare, suggestions).

| Member | Request / response | Behaviour |
|---|---|---|
| One row per position | request: both spreads (P1) | Sampling keeps one row per `(topic, kafka_partition, kafka_offset)`: the newest recorded copy (`QUALIFY row_number() OVER (PARTITION BY kafka_partition, kafka_offset ORDER BY recorded_at DESC) = 1` on the narrow first pass), so redelivered copies don't count twice. `windowTotal` counts positions. Entity-table sampling (`entity_only`) already samples distinct positions. |
| `spread` | request: `newest` (default, today) \| `even` | `even`: a first query reads only `(kafka_partition, kafka_offset, kafka_timestamp, octet_length(kafka_value))` of the window, counts it (`windowTotal`), and keeps every k-th row in `(kafka_timestamp, kafka_partition, kafka_offset)` order with k = ⌈total / sample⌉; if the kept rows' value bytes exceed the 64 MiB cap, k grows until they fit (`truncated: true, truncatedReason: "bytes"`), so a cap thins the sample evenly instead of cutting off the older part. A second query fetches the kept rows by position within the window. Both on the timeline pool inside the existing 10 s sampling timeout. |
| `windowTotal` | response | Rows in the window (both spreads; for `newest` from the same count query only when `spread=even`, else omitted). |
| `sampleId` | response; request alternative to `from`/`to`/`sample`/`messages` | The evaluated sample is kept in memory on the node for 5 min after last use (LRU, at most 256 MiB of values per node). A request with `sampleId` skips sampling and evaluates the same messages, so counts compare across edits and the sampling query runs once per sample. Unknown or evicted id: `410` with a new error code `ERR_SAMPLE_EXPIRED` (a typed exception added to `docs/error-handling.md`); the UI then re-samples silently. "Refresh sample" in the preview header asks for a new sample. A node behind a load balancer without affinity just misses and re-samples. |
| `winners` | response, per message | `{<type>: <ordinal>}`: the deciding matcher's position for every type with an id. Needed because `matched` carries matcher ids, which new draft matchers don't have. |
| `compare` | request flag; response per message `stored`, totals `compare` | See §7.8. |
| `suggest` | request `{type}` (P1) or `{kind: "messageType"}` (P2); response `suggestions[]` | See §6.2. Computed inside the 10 s evaluation budget; skipped when less than 1 s is left (`suggestionsTruncated: true`). |
| `messageTypes` | request candidate (P2); response per message `messageType`, totals `typeHits: [{ordinal, hits}]` | Evaluates tagging rules (§9.2). Omitted: the stored rules. |
| `fieldIssues` | response per message (P2) | `{<field>: "coerced" \| "invalid" \| "non_scalar" \| "too_long" \| "duplicate_key"}` for every field in `skipped`, so the editor can say why. |
| Entity-table sampling | request on an `entity_only` topic (P1) | Today a `400`. Instead the window is sampled from the entity tables of the types the topic feeds: distinct positions (`topic`, `kafka_partition`, `kafka_offset`) of rows with `topic = ?` in the window, payload from any copy, same spreads and caps. Response flag `sampledFrom: "entity"` and per message `storedIn: <type>` (a type whose table holds it, for the record lookup of §6.1); the UI labels counts "only messages that matched an entity when recorded (unmatched ones were not stored)". |
| Supersede | header `X-Joxette-Preview-Session: <uuid>` | A newer preview with the same session id cancels the older one still running on that node: its sampling statement is cancelled (`StreamQueryExecutor` run cancel) and its evaluation loop stops at the next message (the loop already checks its time budget per message). The older request answers `409 ERR_CONFLICT` `reason: "superseded"`, which the UI ignores. |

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
  `staleTime` 5 min, so undo/redo and toggling views reuse results.
- **Errors** keep the last good result on screen, marked stale (§14).

### 7.4 Limits shown

| Limit (server) | Shown as |
|---|---|
| `sample` ≤ 2000, `messages` ≤ 100 (1 MiB each) | The data toggle offers exactly 500 / 2000; the "This message" mode sends one. |
| 64 MiB of sampled values (`truncatedReason: "bytes"`) | "Sample thinned to 1,412 messages: values exceed 64 MiB" (`even`) or "only the newest 1,412 fitted" (`newest`). |
| 10 s evaluation (`truncatedReason: "time"`) | "Evaluated 1,630 of 2,000 messages within 10 s"; coverage numbers say "of 1,630". |
| Sampling query timeout (`503`) | "The preview timed out reading the window: try a shorter window." with Retry. |
| `windowTotal` | "sampled 2,000 of 71,782 messages, evenly spread". |

Counts are over messages, not rows: the sample keeps one row per position (the newest recorded copy, §7.2), so a
redelivered message counts once. The stored-id comparison (§7.8) still reads every stored copy.

### 7.5 Hits & misses view

- **Lanes:** one per stored message type (the general row's `message_type`; `(none)` for null), at most 12 lanes by
  count plus "other". Each event is a tick at its `timestamp`: **hit** in the colour of its deciding matcher
  (`winners`), **miss** (no id for the editor's type) hollow in the warning colour, **conflict** (the message has an
  entry in `conflicts` for this type) as a hit with an outline. Shape and outline carry the meaning, never colour alone.
  The lane caption gives "412 matched", "23 uncovered", "4 · 2 conflicts" as drawn.
- **Renderer:** the stream timeline's `StreamCanvas` with `CanvasLane.mode = 'events'` and `StreamEvent`s synthesized
  from the preview messages (`lane` = message type, `colour` = the deciding matcher's label or `miss`), plus
  `StreamLanes` for the gutter (pin and hide are local state; reorder off; colour picker off). `ColourLegend` shows the
  matcher labels (`matcherLabel`: Name or `#<position>`) with the legend's hover highlight. The view uses the sample's
  own span as its time axis (`View` from first to last timestamp), not the global window.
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
  unknown. Entity tables are partitioned by `(bucket, epoch_month(recorded_at))` and sorted by `entity_id`, so the cost
  is reading the five narrow columns of the row groups whose `kafka_timestamp` stats overlap the sample's span: small for
  "Latest 500", up to the whole span of the table for a long window.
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
- **Erased ids (P3):** once the erasure ledger exists (§11.5), compare marks a draft id that the ledger lists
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
    dialog (§11.13) prefilled with the preview's window (Timeline window mode) or the last 24 h.
- A rename-only draft saves directly (names aren't in the stamp and change no stored data).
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
    UNIQUE (topic, ordinal)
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
  At most 32 rules; exact duplicates (same source, expression and label) are a `400`.
- Tagging rules are not part of the stamp (index spec §7.1), so saving them changes no metadata; it changes the
  `message_type` of new general rows and of new entity rows whose matcher is unnamed.

### 9.2 Editor

- The list shows, per rule, the label (or "label from value"), source and expression, and from the preview the labels
  it produced ("marketSet · resultSet · fixture · 477 of 500") or "never reached in the preview".
- The preview uses `messageTypes` (§7.2): lanes per **draft** type in hits & misses; misses = messages without a type.
  Compare (`stored.messageType`) gives "12 would change type". No By entity view.
- Suggestions: discriminators (§6.2); when the sample's values are mostly single-key objects whose keys differ, the
  first suggestion is a `firstKey` rule.
- Save summary: changed types vs stored, untyped messages; "Save, then re-route a window…" with scope "message types"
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
  32 members (2 entity types count 2 each)" follows index spec §5.7.
- Save: `PUT …/index/fields` with `If-Match`; "Save, then re-index a window…" opens the re-route dialog with scope
  "entities and index" (§11.2), which rewrites the window's metadata.

## 11. Re-route a window (P3)

### 11.1 What it does

For one topic and a window `[from, to)` of `kafka_timestamp`, the job makes the stored rows equal to what ingest would
write for those messages **with the rules saved now**:

- entity rows of every entity type the topic feeds (right id, bucket and `message_type`; rows added for newly matched
  messages, removed for messages that no longer match);
- the general rows' `message_type` (tagging rules) and `metadata` (entities, matched, fields, stamp);
- `known_entities` for every id it touched.

It never changes the rules, and it never touches rows outside the window, rows of other topics, or entity types the
topic no longer feeds.

### 11.2 Scope

`scope` is a non-empty subset of:

- `entities` — entity rows of the topic for every entity type its current config routes (the types of its current
  stamp, i.e. `MessageRouter.routedEntityTypes(topic)`), and the general rows' `metadata`. All routed types are always
  processed together, because a general row's `metadata.entities` holds all of them: re-routing one type alone would
  leave the row naming stale ids of another. This scope also re-indexes fields.
- `messageTypes` — the general rows' `message_type`, and the `message_type` of the topic's entity rows whose deciding
  matcher is unnamed (they inherit the general label).

With only `entities`, an unnamed matcher's entity rows take the general row's **stored** `message_type`; with only
`messageTypes`, entity ids and metadata are left as they are.

### 11.3 Source messages

- **`both` and `general` modes:** the general table `lake.main.general_<topic>`; every row in the window is a source
  message (copies of a redelivered message are processed together, by position).
- **`entity_only`:** there is no general table. Source messages are the distinct positions `(topic, kafka_partition,
  kafka_offset)` of the topic's rows in the entity tables of its routed types within the window, with the payload taken
  from any copy. Messages that matched no entity type were never stored and can't be recovered (the canvas note). A
  message whose stored rows would all disappear under the new rules (no type matches it any more) is **left as it is**
  and counted `keptUnmatched`: deleting would destroy its only stored copy.
- **Rows without a source:** entity rows of the window whose position has no general row (general retention shorter
  than the entity type's, a topic truncate, a quarantined partial write) are never touched; counted `noSource`. The
  dialog warns when the window starts before the general table's oldest row (`/timeline/range`).

### 11.4 Per chunk

The window is split into chunks of at most `joxette.reroute.chunk-messages` (default 50 000) source messages, as
half-open `kafka_timestamp` ranges found by a planning scan of narrow columns (`kafka_timestamp` only, counted per
minute). Each chunk:

1. **Plan** (job connection, no locks): read the source messages (positions, `kafka_timestamp`, `recorded_at`, key,
   value, headers, `message_type`, `metadata`), and for each routed type the stored entity rows at those positions
   (`topic = ? AND kafka_timestamp` in the chunk AND position in the set; no bucket pruning, the stored id is unknown).
   This lookup is exact by design: it takes no `recorded_at` slack for partition pruning (settled, §18), because the
   entity writer stamps `recorded_at` separately from the general writer and a slack would miss late rows.
2. **Compute** with the pinned rules (§11.9) through the router's own code (`MessageRouter` snapshot evaluation:
   `MessageIndexer`, the `Label` rule, `computeBucket` with the type's current bucket count), so a re-routed row is
   byte-for-byte what ingest would write for that message now, apart from the stored-text caveats of §7.9. The desired
   set D = per (type, position) one entity row `{entity_id, bucket, message_type, metadata}`; S = the stored rows. A
   stored row matches D when its (type, position, `entity_id`, `bucket`) equal a desired row's; copies of a redelivered
   message that match are all kept (duplicates stay harmless, deduplicated on read).
3. **Lock**: `CompactionLockManager.tryAcquireExclusive` (which also excludes same-process holders, as truncate, GDPR
   delete and retention use it) for `topic:general_<topic>` (when the table exists) and `entity:<type>` for every routed
   type. Busy (a merge, retention, an erasure, a truncate): wait with backoff, status `WAITING_LOCK`, up to
   `joxette.reroute.lock-wait` (default 10 min), then the job stops as `INTERRUPTED` (resumable).
4. **Apply**, in one DuckLake transaction:
   - read the erasure ledger (§11.5) and the types' retention cutoffs **now**, after the locks;
   - drop from D every row whose (type, id) is erased (`skippedErased`) or whose `recorded_at` is older than its type's
     retention cutoff (`skippedExpired`);
   - delete S \ D (rows whose id or bucket differs, or that the new rules don't produce) by exact row identity
     (`topic`, position, `entity_id`, `recorded_at`);
   - insert D \ S. An inserted row keeps the `recorded_at` of the entity row it replaces at that position, else the
     general row's (oldest copy): entity partitions and retention keep following the original recording time, and a
     re-route never extends a row's life;
   - `UPDATE` in place the rows of S ∩ D whose `message_type` or `metadata` differ;
   - update the general rows per §11.4.1;
   - commit. Rows appended after the plan step (late messages, redeliveries) are not in S and are left alone: they were
     routed by the rules already saved (§11.9).
5. **After commit** (shared connection, `synchronized(duckDB)`; one DuckDB transaction can write only one attached
   database): `known_entities` per §11.7, then the job row's progress.
6. Release the locks.

A chunk is idempotent: re-running it against its own result finds D = S and writes nothing, so a resumed or repeated job
is safe.

#### 11.4.1 General rows: the metadata invariant

Every path that changes entity rows while general rows stay must keep index and decode in agreement (index spec §8.3).
The job uses one rule per source message, decided in the apply transaction:

- **Write new metadata** (the pinned plan's JSON through `from_json(?, '<schema>')::VARIANT`, exactly as the writers
  bind it, index spec §5.2) when all of these hold: `joxette.index.enabled`, the topic's pinned plan is usable, its stamp
  is in `metadata_index_stamps` with `written_from` set (checked once at job start and again before each chunk; the
  scrub gate of `IndexedTopics` keys on it), and every routed type's entity rows at that position now equal D (nothing
  of the message was skipped as erased or expired).
- **Otherwise set `metadata = NULL`** if it isn't already (the same effect as the erasure scrub): the row falls back to
  decoding, whose probes read the entity rows as they now are.
- Only rows whose `metadata` or `message_type` actually differ are updated (compared in Java on parsed values), so
  unchanged rows cost nothing but the read. With the index enabled, though, nearly every row of the window gets a new
  stamp: an `entities` job is then a re-index of the window and rewrites its general files (compaction-sized, as the
  canvas says).
- Entity rows inserted or updated by the job carry the same metadata text as their general row, or `NULL` under the
  second rule (index spec §5.6).
- The job is thus a fifth path that removes entity rows while general rows stay, next to the four of index spec §8.3
  (GDPR delete, entity retention, entity truncate, entity-type delete), and it keeps their invariant in the same
  transaction; `docs/metadata-index.md`'s list is extended accordingly. On a topic without a written stamp
  (`IndexedTopics`), no general row carries metadata, so the job neither reads nor nulls it there.
- Re-routed rows are history: they are not published on the live recording bus, so open follow sessions don't see them.
- Out of scope, as the index spec's known item for erasure: entity rows of types the topic no longer routes keep their
  metadata naming old ids of other types; no read uses those members (index spec §14 q11).

### 11.5 GDPR erasure must not be undone

An erasure (`DELETE /v1/cassettes/entities/{type}/{id}`) deletes the id's entity rows and `known_entities` row and scrubs
the general rows' metadata, but the general rows stay, payload included. Re-computing ids from them would re-create the
erased entity. P3 therefore adds an **erasure ledger**, a plain DuckDB config table next to the others:

```sql
CREATE TABLE IF NOT EXISTS entity_erasures (
    entity_type  VARCHAR NOT NULL,
    key_id       VARCHAR NOT NULL,     -- which ledger key made the digest
    id_digest    BLOB    NOT NULL,     -- HMAC-SHA-256(key, entity_type || 0x00 || entity_id); never the id itself
    erased_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (entity_type, key_id, id_digest)
);

CREATE TABLE IF NOT EXISTS entity_erasure_ledger_info (
    installed_at TIMESTAMPTZ NOT NULL  -- one row, written when the table is first created (P1 upgrade)
);
```

**Digest and keys.** A plain hash of a low-entropy id (order numbers) is reversible by brute force, so digests are keyed:

- `joxette.security.erasure-ledger-key` (`<keyId>:<secret>`, secret ≥ 32 bytes base64) is the current key; new rows are
  written with it. `joxette.security.erasure-ledger-previous-keys` lists retired keys in the same form. Key ids match
  `[a-z0-9-]{1,32}`.
- Digests must be stable across restarts and nodes, so there is no random per-process key (unlike the cursor signing
  key). When no key is set, erasures are **never blocked**: rows are written with a fixed derived key (key id
  `derived`, secret = SHA-256 of the constant `joxette-erasure-ledger-v1`) and a startup WARN says the ledger is guessable
  until a key is configured.
- **Checks try every known key:** for each (type, id) the job computes the digest under the current key, every previous
  key and `derived`, and looks up `(entity_type, key_id, id_digest)` for each; a hit under any of them counts as erased.
  The job loads the type's ledger rows once per chunk (they are few) and checks in memory.
- **Rotation:** add the new key as current and move the old one to `previous-keys`. Old rows stay valid because rows
  record their `key_id`; they can't be re-keyed (the ids are not stored), so a key must stay configured as long as rows
  with its `key_id` exist. If `entity_erasures` holds a `key_id` (other than `derived`) that no configured key provides,
  those erasures can no longer be checked: the service still starts and erasures keep working (they are never blocked),
  but a startup WARN names the missing key ids, `/health` reports them (`erasureLedger.unknownKeyIds`, never secrets), and
  `POST /reroute-jobs` refuses with `409 ERR_CONFLICT` (`reason: "erasure-ledger-key-missing"`) until the key is
  configured again.
- **Re-route jobs require a configured key:** `POST /reroute-jobs` answers `409 ERR_CONFLICT` (`reason:
  "erasure-ledger-key-unset"`) while only `derived` is available. Rows written under `derived` before a key was set are
  still checked.

- **Erasure writes the ledger first:** the GDPR delete inserts its row (`ON CONFLICT DO NOTHING`, shared connection)
  **before** taking compaction locks and deleting (today `deleteEntityFromCassette` takes the lock first; P1 moves the
  ledger write ahead of it). If the delete then fails, the entry only blocks re-creation of an id
  someone asked to erase, and the request is repeated anyway (it is idempotent). The ledger write ships in P1, so
  erasures from then on are covered before the job exists.
- **The job reads the ledger after taking its locks** (§11.4 step 4). Both orders are then safe: an erasure that
  finished first is in the ledger and its id is skipped; an erasure that starts after the job's ledger read can't
  proceed while the job holds `entity:<type>` (every erasure path takes that lock first with `tryAcquireExclusive` and
  answers `409` when it is held, as during a merge), so it is repeated after the chunk, and its delete then removes every
  row of the id, including rows the job just inserted, because erasure deletes by `entity_id` across the whole table
  (`docs/metadata-index.md`, "Erasure is not bucket-pruned") and scrubs the general rows at their positions. An erasure
  request during a running job can therefore get `409` and must be repeated, exactly as during a compaction merge; the
  job releases its locks between chunks.
- A message whose id is erased keeps no entity row for that type, and its general row gets `metadata = NULL` (§11.4.1).
- **Erasures before the ledger:** ids erased before P1 aren't in it. A job whose window starts before
  `entity_erasure_ledger_info.installed_at` is refused (`400 ERR_VALIDATION`, field `confirmPreLedgerErasures`) unless the
  request carries `confirmPreLedgerErasures: true`. The re-route dialog shows a warning with a checkbox naming the risk
  ("Erasures made before <installed_at> are not recorded: re-routing this window can re-create entities that were erased
  then. I have repeated those erasure requests or accept the risk.") and sends the flag only when ticked; the flag is
  stored on the job row. The release notes ask operators to repeat past erasure requests (idempotent: they now record
  the ledger entry).
- The ledger is never pruned in v1 (rows are 50 bytes); ingest does not consult it (new messages are new processing,
  as today).

### 11.6 Retention

- The job never inserts an entity row older than its type's retention cutoff (`skippedExpired`), computed at apply time,
  so it can't bring back data retention was about to delete or just deleted.
- Retention and the job serialize per chunk through the compaction locks; a retention run that deletes rows of the
  window between plan and apply simply makes the job's deletes find nothing.
- General retention is not affected: the job only updates general rows.

### 11.7 `known_entities`

After each chunk commits, for every (type, id) the chunk removed or added, the row is recomputed from the entity table
(`count(*)`, `min`/`max(recorded_at)`, distinct `topic`s; filtered on `entity_id IN (…)` only, without bucket pruning, so
rows written under an earlier bucket count are included) and upserted, or deleted when the count is 0. It runs on the
shared connection inside `synchronized(duckDB)`, in batches of 500 ids. A failure marks the job `knownEntitiesStale`
(the lake data is already correct) and the job page offers "Rebuild known entities"
(`POST /v1/cassettes/entities/rebuild-known-entities`). Erased ids have no rows and are never re-added.

### 11.8 Where it runs; connections and conflicts

- **Placement:** on a node with the `compaction` role (CLAUDE.md, Compaction → Placement). `POST` stores the job as
  `PENDING` in `reroute_jobs` (a config table, so every node reads it); compaction-role nodes poll for pending jobs every
  5 s and claim one with a conditional update (`SET status = 'RUNNING', node = ? WHERE id = ? AND status = 'PENDING'`).
  `POST` answers `503` when `CompactionNodeAvailability.available()` is false. Cancel and status work from any node
  through the row, so no request forwarding is needed.
- **Connections:** never the shared monitor for lake work. The job has its own `DuckDBConnection#duplicate()`
  (`rerouteDuckDbConnection` in `DuckDBConfig`, `http_timeout=30`, synchronized on itself) for planning, computing and
  applying. The shared connection is used only for the short config-table writes (`reroute_jobs`, `known_entities`,
  reading `entity_erasures` before the job starts), each inside `synchronized(duckDB)`.
- **Commit conflicts:** DuckLake fails a commit that deletes from or updates a table another transaction appended to
  meanwhile. Live recording of the topic appends to its general table and to the shared entity tables continuously, so:
  - the apply transaction retries 5 times with backoff (200 ms, doubling), like retention;
  - then the chunk is halved (down to 1 000 messages) and retried;
  - then, if this node records the topic, the apply step runs on the write channel's drain between batches
    (`DuckLakeWriteChannel.submitMaintenance`, on the drain's own connection), where no append of this process can commit
    meanwhile. Drain chunks are sized adaptively to keep each apply under 500 ms (halving when exceeded), because
    recorders wait while it runs; a task not started within 30 s is withdrawn and the chunk retried later;
  - a topic recorded on another node (catalog mode) keeps retrying on the job's connection; after
    `joxette.reroute.max-chunk-attempts` (default 20) the job stops as `INTERRUPTED`.
- **Exclusivity:** one active job per topic (`POST` returns `409 ERR_CONFLICT` naming the active job; a claim that finds
  another `RUNNING` job for the topic fails its own job), at most `joxette.reroute.max-concurrent` (default 1) per node.
  Compaction is not blocked for the job's duration: locks are held per chunk only.
- **After the last chunk** the job asks the compaction singleton for a run on its targets (the routed entity types and
  `general:<topic>`, as `POST /compaction/trigger` would) to merge the small files its inserts created; a busy singleton
  is fine, the file-count monitor catches up.

### 11.9 Pinning the rules

At start (claim), the job copies from the router snapshot the topic's rules it will apply: its `TopicIndexPlan` (entity
rules with matcher ids, fields, schema, stamp), its tagging rules, and the routed types' bucket counts, into
`reroute_jobs.pinned` (JSON), plus their `version`s (§5.6). Before each chunk it compares them with the live snapshot:

- equal: continue;
- different (someone saved again): the job stops as `SUPERSEDED` after the current chunk; chunks done stay consistent
  with the rules they used, and the UI offers "Re-route again with the current rules" for the rest of the window.

`POST` accepts the versions the UI saved (`expected: {matchersVersions, rulesVersion, fieldsVersion}`); a mismatch at
`POST` is `412 ERR_PRECONDITION_FAILED`, so "Save, then re-route" can't start a job on someone else's newer rules
without the user seeing them. `to` is capped at the job's start time: later messages are routed by the saved rules at
ingest.

**Every live node must have applied the pinned rules first.** Peers reload on the config change event
(`EntityConfigWatcher`), but a node can lag, and batches routed before its reload may still sit in its write channel. So
each node reports the rules it has applied, and the job waits for all of them before its first chunk:

- **What a node reports:** a map topic → applied rules version, the same `version`s the job pins (matchers per routed
  type, tagging rules, fields, bucket counts). A node reports a topic's new version only after its router reloaded
  **and** its write channel has committed or dropped every batch routed with an older snapshot. The drain tracks the
  snapshot generation of each batch; the report waits for the oldest queued generation to pass the reload.
- **Catalog mode:** a new column `joxette_instances.applied_rules JSON`, written with each heartbeat and right after such
  a report.
- **`pekko-management` mode:** each member publishes the same map through Pekko Distributed Data (an `LWWMap` keyed by
  member address, updated with `WriteLocal` and gossiped). Live nodes are the `Up` members.
- **Waiting:** after the claim the job is `WAITING_CONFIG` (a new status) until every live node reports the pinned
  versions for the topic, polling every 2 s, for at most `joxette.reroute.config-sync-timeout` (default 2 min). Past
  that it fails as `FAILED` with `error.reason = "config-not-applied"` and the lagging nodes named. A node that leaves
  (no heartbeat, or no longer `Up`) stops counting.
- **Delivery:** this may land late in P3, but P3 is not GA without it. Until it lands, P3 builds use an interim fixed
  delay (`joxette.reroute.start-delay`, 30 s) and say so in the job's status.

### 11.10 API

All under `/v1`, writes need `X-API-Key` (§5.7):

| Method | Path | Description |
|---|---|---|
| `POST` | `/reroute-jobs` | Body `{topic, from, to, scope: ["entities", "messageTypes"], expected?}` → `202` with the job. `400` window invalid or longer than `joxette.reroute.max-window` (default 31 days), topic unknown or (for `entities`) routing no entity type; `409` active job for the topic, no erasure-ledger key configured, or a ledger key id no configured key provides (§11.5); `400` a window starting before the ledger's `installed_at` without `confirmPreLedgerErasures: true`; `412` stale `expected`; `503` no compaction node. Body also takes `confirmPreLedgerErasures`. |
| `GET` | `/reroute-jobs?topic=&limit=` | Jobs newest first (default 20). |
| `GET` | `/reroute-jobs/{id}` | The job (below). |
| `DELETE` | `/reroute-jobs/{id}` | Cancel: sets `cancel_requested`; a running chunk finishes or rolls back (its transaction is atomic), then `CANCELLED`. `PENDING` jobs are cancelled at once. Terminal jobs: `409`. |
| `POST` | `/reroute-jobs/{id}/resume` | `INTERRUPTED` → `PENDING`, continuing at the first unfinished chunk; `409` if the pinned rules are no longer current (start a new job instead). |

Job representation: `{id, topic, from, to, scope, status, node, createdAt, startedAt, finishedAt, pinned: {stamp,
versions}, progress: {chunksTotal, chunksDone, messagesTotal, messagesDone, currentChunk: {from, to}, etaSeconds},
counts: {messagesRead, entityRowsDeleted, entityRowsInserted, entityRowsUpdated, idsChanged, generalRowsUpdated,
messageTypesChanged, metadataNulled, skippedErased, skippedExpired, keptUnmatched, noSource, conflictRetries,
drainChunks}, knownEntitiesStale, error}`.

`status` ∈ `PENDING`, `WAITING_CONFIG`, `RUNNING`, `WAITING_LOCK`, `CANCELLING`, `CANCELLED`, `SUCCEEDED`, `FAILED`, `SUPERSEDED`,
`INTERRUPTED`. A node that starts up and finds its own jobs `RUNNING`, or any node that finds a `RUNNING` job whose node
has no live `joxette_instances` heartbeat, marks it `INTERRUPTED`. Resuming is explicit, so an operator sees an
interrupted rewrite instead of having it restart behind their back.

`reroute_jobs` (config table, next to `export_jobs`): the columns above plus `pinned JSON`, `chunk_bounds JSON`,
`cancel_requested BOOLEAN`. Terminal jobs are kept 90 days; it is also the audit history (what window, which rules,
what changed).

### 11.11 Observability

- Meters (no ids, offsets or job ids as tags): counter `joxette.reroute.rows{topic, outcome}` with `outcome` ∈
  `inserted`, `deleted`, `updated`, `general_updated`, `skipped_erased`, `skipped_expired`, `kept_unmatched`;
  timer `joxette.reroute.chunk{topic, path=job|drain}`; counter `joxette.reroute.conflicts{topic}`; gauge
  `joxette.reroute.active` (retained in `JoxetteMetrics.retainedGaugeState`).
- Telemetry: one root span `joxette.reroute` per job with `joxette.maintenance=true` and attributes mirroring the job
  row's counts; chunk work as span events. Cross-thread work carries the `Observation` like other maintenance runs.
- Logs: INFO at start (topic, window, scope, pinned stamp), per 10 chunks, and at the end with counts; WARN on
  `INTERRUPTED`, `SUPERSEDED`, `knownEntitiesStale`.

### 11.12 UI

- **Dialog** "Re-route a window" (from the editors' header and the save summary): From / To (prefilled), scope
  checkboxes (only those the topic supports; `entities` labelled "Entity ids and metadata index", `messageTypes`
  "Message types"), the explanation from the canvas ("Re-extracts entities and message types for recorded messages in the
  range with today's rules, rewriting the affected files (compaction-sized work, runs on the compaction node)"), the
  `entity_only` note when it applies, the pre-ledger erasure warning and checkbox when the window starts before the
  ledger's install time (§11.5), and an **estimate**: a preview with `spread: "even"` and
  `compare: true` of the chosen window with the stored rules, giving "about 1.7 % of 718,204 messages would change"
  (extrapolated from the sample, labelled as such). Start sends `POST /reroute-jobs` with `expected`.
- **Progress panel** (canvas `Tagging.dc.html`) wherever the topic shows (topic Settings view, the three editors): status
  badge, "Day 4 of 7 · 412,880 of 718,204 messages", a progress bar (`role="progressbar"` with `aria-valuenow`), "1,204
  messages got a different fixture id · 0 errors · about 6 min left", the `WAITING_LOCK` reason, and Cancel job. Polls
  `GET /reroute-jobs/{id}` every 2 s while not terminal (TanStack Query `refetchInterval`), then shows the summary, any
  `knownEntitiesStale` action, and Resume for `INTERRUPTED`.
- **History**: the topic Settings view lists the topic's last 20 jobs.
- The editors hide "Re-route a window…" when `GET /v1/reroute-jobs` is `404` (an older server).

### 11.13 Relation to the index spec's backfill sketch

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
- Tests use axe as the existing `*.a11y.test.tsx` do.

## 14. Empty and error states

| Situation | Shown |
|---|---|
| No matchers yet | Empty list: "No matchers: <type> ids can't be extracted from this topic. Pick a field in a message or accept a suggestion." The preview still runs (everything uncovered) so suggestions appear. |
| Nothing recorded / empty window | "Nothing recorded in this window" with a link to widen it; suggestions empty. |
| Topic in `general` mode (entity editor) | Banner of §8. |
| `entity_only` topic | Note on the sample line (§7.2) and in the re-route dialog (§11.3). |
| `indexEnabled: false` | Info line: "The metadata index is off: matchers still route entity rows; indexed fields are not written." |
| `currentPlanUsable: false` | Warning: "This node records the topic without metadata: its index plan failed to build or register. Routing is unaffected." |
| Preview `400` | Rows marked (§5.4); last good preview dimmed "Preview of an earlier draft". |
| Preview `503` (timeout, pool busy) | Last result kept and marked stale; "The preview timed out" with Retry, and for windows "try a shorter window". |
| Sample expired (`410 ERR_SAMPLE_EXPIRED`) | Silent re-sample. |
| `401` | Read-only mode (§5.7). |
| Save `400` / `409` | Rows marked; nothing saved. |
| Save `412` | Conflict dialog (§5.6). |
| Fields save `503` | "Saved; recorded without metadata until the next reload" (§5.5). |
| Re-route `503` | "No compaction node is available to run the job." |
| Re-route `INTERRUPTED` / `SUPERSEDED` / `FAILED` | Panel with the reason, counts so far and Resume / Re-route again. |

## 15. API changes at a glance

| Phase | Change |
|---|---|
| P1 | `POST /topics/{topic}/index/preview`: `spread`, `windowTotal`, `sampleId` (`410 ERR_SAMPLE_EXPIRED`), `winners`, `compare`, `suggest {type}`, entity-table sampling for `entity_only`, `X-Joxette-Preview-Session`, indexed error `field` names. |
| P1 | `GET /entities/{type}/sources/{topic}/matchers` (new, with `ETag`); `matchersVersion` in `GET /entities/{type}/sources`; `If-Match` on `PUT …/matchers`; `ETag` on matcher writes; `412 ERR_PRECONDITION_FAILED`. |
| P1 | GDPR delete writes `entity_erasures` first (HMAC digests with key ids, `entity_erasure_ledger_info`, `joxette.security.erasure-ledger-key` / `-previous-keys`). |
| P2 | Tagging rules model (§9.1): `GET/PUT/POST/PATCH/DELETE /topics/{topic}/matchers[/{id}]` with ids, ordinals, `labelFrom`, `ETag`/`If-Match`; deprecated label paths for one release. Preview: `messageTypes`, `typeHits`, per-message `messageType`, `fieldIssues`, `suggest {kind: "messageType"}`. `If-Match`/`fieldsVersion` on `PUT /topics/{topic}/index/fields`. |
| P3 | `/reroute-jobs` (§11.10); `reroute_jobs` table; `rerouteDuckDbConnection`; `joxette.reroute.*` properties (`chunk-messages`, `lock-wait`, `max-chunk-attempts`, `max-concurrent`, `max-window`, `config-sync-timeout`, interim `start-delay`), shown in `/config/runtime`; compare `erased`; `confirmPreLedgerErasures`; applied-rules reports (`joxette_instances.applied_rules`, Distributed Data in pekko mode). |
| P4 | UI only. |

Every change is documented in `docs/openapi.json` (regenerated, additions only except the deprecations), `docs/metadata-index.md`
(preview, versions, ledger, re-route) and the CLAUDE.md REST tables.

## 16. Testing

**UI units (Vitest):**

- `ruleDraft` reducer: add/insert/edit/delete/move, dirty after edit-and-revert (not dirty), undo of a delete keeps the
  id, re-add without id; `toEntries` per kind (ids kept, Name omitted when empty); session restore with a stale base.
  Parameterized tables (`it.each`) rather than repeated cases.
- Path → expression: `SEGMENT` keys, bracket escaping, arrays, depth > 6 refused for fields; `$.value.` stripping and
  envelope removal for the field suggestions endpoint; type and name proposal from a picked value.
- Preview request builder per mode; latest-wins with fake timers (debounce, abort, stale response dropped, `sampleId`
  reuse, `410` re-sample); aggregation of hits/misses lanes, coverage rows, by-entity lanes (top 20, "+N more", "No id"),
  compare totals; save-summary lines including truncated and compare-skipped variants.
- Components (RTL + axe): keyboard reorder and its announcement, inline edit Enter/Escape, conflict dialog actions,
  read-only `401` mode, progress panel polling stop on terminal status.

**UI e2e (Playwright, mocked API, port 5179, `ui/e2e/matcher-editor.e2e.ts`):** open from the entity page; pick
`$.coverage.fixtureId` in the message viewer → row added → preview re-requested with `sampleId` → counts update; accept
and dismiss a suggestion; drag reorder and Alt+↓; Save → summary dialog → PUT body (ids, order) and `If-Match`; `412` →
Keep mine; tagging editor with `labelFrom: value`; fields editor with a locked type and a `warnings[]` block; re-route
dialog → job progress → cancel. Never the dev server on 5173 or a running Joxette.

**Backend:**

- Preview: `spread=even` picks every k-th row exactly and thins evenly at the byte cap; `windowTotal`; `sampleId` reuse,
  eviction and `410`; `winners` for id-less matchers; compare with copies stored under different ids, erased and
  quarantined positions, and its timeout fallback; suggestions thresholds and ranking (parameterized); entity-table
  sampling for `entity_only`; supersede cancels the older request; error `field` names.
- Versions: canonical version is order- and name-sensitive; `If-Match` match / mismatch / absent on all three `PUT`s.
- Tagging migration (P2): a pre-migration table keeps its evaluation order and labels; `labelFrom: value` label rules
  (length, charset → falls through); `labelFrom: firstKey` (parameterized: object, empty object, array, scalar, invalid
  JSON, duplicate key anywhere, key failing the charset → no label and the next rule runs; key order as recorded).
- Preview sampling keeps one row per position (the newest recorded copy) in both spreads; `windowTotal` counts positions.
- Erasure ledger: digests stable across restarts; current, previous and `derived` keys all checked; startup refuses a
  ledger `key_id` no configured key provides is reported (WARN, `/health`) and blocks re-route jobs but not erasures or
  startup; erasures still succeed with no key (WARN); `POST /reroute-jobs` refuses
  without a key and refuses a pre-ledger window without the confirmation flag.
- Re-route job on a real DuckLake (local `DATA_PATH`; inlining both on and off so inlined and Parquet rows are covered),
  written through the recorder's path:
  - **Exactness:** record a corpus with rules A, save rules B, re-route the whole window; then every entity table, every
    general row's `message_type` and `metadata`, and `known_entities` equal a second lake that recorded the same corpus
    with rules B from the start (per position; `recorded_at` excepted where the job keeps the original by design).
  - **Index equals decode:** after the job, `MetadataIndexReadExactnessTest`'s comparison (density, values, events with
    `read-enabled` true vs false) holds on the re-routed window, including windows mixing pre-index rows, index-off jobs
    (`metadata` nulled) and index-on jobs.
  - **Erasure:** erase an id, re-route → no row of it anywhere, general metadata NULL at its positions; the race in both
    orders (hooks between plan and apply, and an erasure waiting on the job's locks) never leaves a row of the erased id.
  - **Retention:** rows older than the entity cutoff are neither inserted nor brought back; `recorded_at` kept.
  - **`entity_only`:** re-attribution between types; `keptUnmatched` rows untouched.
  - **Idempotence and resume:** a second run of the same job writes nothing; kill after chunk k, resume, result equals an
    uninterrupted run; cancel mid-chunk leaves the chunk fully applied or not at all (fault injection in the apply
    transaction).
  - **Conflicts:** a concurrent appender on the topic forces retries, halving and the drain path; results still exact.
  - **Supersede and `412`:** rules changed mid-job → `SUPERSEDED` after the chunk; stale `expected` → `412`.
  - **Config sync:** a node that hasn't reported the pinned versions (or still has older batches queued) keeps the job in
    `WAITING_CONFIG`; past the timeout it fails as `config-not-applied` naming the node; a node that leaves stops
    counting. Both clustering modes.
  - Performance guard (not a CI gate): a 7-day, 1M-message window, wall time and bytes rewritten, with the index on and
    off.
- End-to-end (Testcontainers Kafka + service): save new matchers while recording, re-route the last hour while the topic
  keeps receiving messages, then verify per position as above and that the recorder never degraded.

## 17. Phased delivery

Each phase ships on its own and leaves the product consistent.

| Phase | Contents | Depends on |
|---|---|---|
| **P1** | Entity matcher editor (§4–§8): draft, list with DnD/keyboard, pick/suggest/type, both preview views, compare, save summary without the re-route button; preview extensions and list versions (§15 P1); `SourceCard` read-only with "Edit matchers"; topic Settings "Entity sources" links; erasure ledger write. | Release C of the index (as built) |
| **P2** | Tagging rules model and editor (§9), indexed fields editor (§10), preview `messageTypes`/`fieldIssues`, playground retired (§3.3). | P1 components |
| **P3** | Re-route job (§11) and its UI; applied-rules reports and the config wait (§11.9, required before P3 GA); "Save, then re-route…" and "Save, then re-index…" in all editors; compare `erased`. | P1 (ledger, versions); P2 for the tagging scope (a P3 before P2 offers `entities` only) |
| **P4** | `matcher:<type>` timeline wiring (§12). | none (server already has it) |

## 18. Settled decisions and open questions

Settled after review (2026-12-09):

1. **Erasures before the ledger:** P3 refuses windows starting before the ledger's install time unless the request
   carries `confirmPreLedgerErasures: true` (dialog warning + checkbox), plus a release note (§11.5). An explicit,
   recorded acknowledgement beats a note nobody reads.
2. **Ledger digest:** HMAC-SHA-256 with a deployment key, rows carrying a `key_id`, all known keys checked, and a fixed
   derived key with a WARN when none is set, so erasures are never blocked; re-route jobs require a configured key
   (§11.5). Digests must be stable and not brute-forceable.
3. **Preview and the API key:** the preview keeps requiring `X-API-Key` (§5.7). It is costly and shows message content;
   no exemption is worth a new rate limiter.
4. **First object key:** tagging rules get `labelFrom: firstKey` with exact semantics (§9.1). The canvas's polymorphic
   topics need it, and Jayway can't express it.
5. **Entity-row lookup:** the job stays exact, with no `recorded_at` slack (§11.4). Correctness outranks the scan cost.
6. **Stragglers:** nodes report the rules they have applied, and the job waits for every live node, bounded, then fails
   clearly (§11.9). Required before P3 GA, because a fixed delay can't prove the rules are applied everywhere.
7. **Per-type re-route:** none. Processing every routed type keeps `metadata.entities` consistent, and one mode is
   simpler.
8. **Duplicate copies in the preview:** sampling keeps one row per position, the newest recorded copy (§7.2), so counts
   are per message.

Open questions:

1. **Cost of one row per position on long windows.** The dedup window function runs over every row of the window's
   narrow columns, inside the 10 s sampling timeout. If it times out on large windows, should `spread=even` dedup only the
   kept rows (exact per message, but `windowTotal` would count rows), or should the UI cap the window length?
2. **Key loss.** If a ledger key is lost, the rows written under it can no longer be checked and re-route jobs stay
   refused. Is an explicit operator override (`joxette.security.erasure-ledger-abandoned-keys`, accepting that those erasures are
   no longer honoured by re-route) needed, or is "restore the key" the only path?
3. **Applied-rules map size.** `joxette_instances.applied_rules` holds one 16-hex version per (topic, rule set) on every
   heartbeat. With many topics, should nodes report a single digest of the map plus the full map only when it changes?
