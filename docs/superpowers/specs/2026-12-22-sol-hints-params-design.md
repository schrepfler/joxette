# Parameters, nested fields and field hints in the SOL editor — design

First part of phase 5 of `2026-12-21-sol-replay-stream-editor-design.md` (its 5.3, and the field half of 5.2). Richer menus
and timeline editing get their own designs.

## Why

- The server takes parameter values for the preview, table, estimate and replay, but the UI never sends any. A stream with
  `param cap = 5min` replays with 5 minutes unless its query is edited.
- Writing a condition means knowing which fields an event has and what they contain. The editor suggests field names
  for the whole entity type, no types and no values, and some of what it suggests is wrong (checked against the engine):

| Suggested today | What SOL does |
|---|---|
| `$.value.plan` | parse error, SOL has no such paths |
| `A.address.city` | parse error, only top-level fields can be read |
| `A.plan = 'pro'` | parses, never matches: `A.plan` is a list |
| `A[0].plan = 'pro'` | works |
| `A[0].n = 5` | parses, never matches a JSON `5`: whole numbers of different Java types are never equal (`>= 5` works) |
| `A[0].plan in ('pro', 'free')` | parse error, SOL has no lists of values |
| `match A(orders.events)`, `match A('x')` | parse error / never matches: events named by a topic with dots can't be written |

## Goals

1. Try parameter values in the editor, and give them when replaying, without editing the query.
2. SOL reads nested fields (`A[0].address.city`), and the conditions people naturally write do what they say.
3. The editor suggests, per event, only what SOL accepts: fields with a likely type, and their common values.
4. Hints come from sampled messages and the metadata index. No schema registry (see `docs/roadmap.md`) and no DuckDB
   community extension.

Non-goals: hints for topic SOL beyond correct names; filter menus on chips (next design, uses these hints); writing
nested fields; saving parameter values with a stream; types that change what SOL accepts.

Anti-goals: a hint presented as a rule (a sample can't show that a field doesn't exist); a slow or failed hint request
that delays or blocks typing, the preview or a replay.

## Approaches

**Who computes the hints.** DuckDB picks the recent messages of each event, Java reads them (picked): `JsonFieldSampler`
already walks messages this way with limits on size, depth and number of paths. DuckDB's `json_tree` with a group-by
gives paths, counts and top values too, but dates stay text and min/max compare numbers as text; it is the fallback if
Java turns out slow. Community extensions (`finetype`, `anofox_tabular`…) are native third-party code in the recording
process, and have to follow every DuckDB upgrade.

**How the UI learns the parameters.** The server returns them (picked). Reading the `param` lines in the browser saves an
API field but is a second parser that can disagree with the real one.

**Nested fields.** SOL reads them (picked by the user), over top-level and indexed fields only.

## Part 1: parameters

### Editor

```
Parameters
 cap    [ 2min ]   default 5min
 plan   [ pro  ▾]  default 'pro'
 [Set as default]  [Reset]
```

- The panel shows under the query when it declares parameters, in the order declared.
- Changing a value updates the preview and every tab, debounced like the query. The query text doesn't change.
- **Set as default** writes the changed values into the `param` lines, as one undo step. **Reset** drops them.
- Inputs by type: duration (`2min`), integer, number, text, checkbox for booleans. An invalid value shows its problem under
  the field and isn't sent; the last good preview stays, marked as not current.
- A value survives edits of the query while a parameter with that name and type is declared. When an edit renames, removes
  or retypes one, the server's `ERR_SOL_PARAM` answer carries the current `params`; the UI drops the values that no
  longer fit and asks once more.
- Values aren't in the page URL or the saved stream, so a reload goes back to the defaults.

### Make this a parameter

The Timing panel gets "Use a parameter" with a name for **Cap at** and **Fixed wait**. Applying writes both changes as one
undo step: `param cap = 2s` after the existing `param` lines (or as the first line), and `$cap` instead of the duration.
The suggested name is `cap` or `wait`, with a number if taken. An invalid or taken name blocks Apply.

### Replay dialog

- Lists every parameter, starting from the editor's values, or the defaults when it opens elsewhere.
- Values go with the estimate and the replay. The estimate follows changes; an invalid value blocks Start and says why.

### API

- `sol-examples` answers gain `params: [{name, type, default}]`, the declarations in order (`[]` without any). `type` is
  `duration | integer | number | string | boolean`; a duration's default is SOL text (`"5min"`), the exact value.
- An `ERR_SOL_PARAM` problem of `sol-examples` and `sol-groups` carries the same `params`.
- `GET /streams` and `GET /streams/{id}` gain `solParams`, the same list, computed when read. It is left out when the stream
  has no SOL or its SOL doesn't parse; it is ignored when sent back.
- Values are sent as today: `params: {cap: "2min", plan: "pro"}`.

## Part 2: SOL

### Nested fields

- After a field, `.name` and `[n]` go one level deeper: `A[0].address.city`, `A[0].items[0].sku`, `A[-1].items[-1].sku`.
- Reading a missing key, a missing position, or into something that isn't an object or list gives null, as a missing
  field does today.
- Without an index on the tag it stays a list with one value per event: `max(A.price.amount)` works.
- Works wherever an expression can stand (`if`, `filter`, `set`, `replace … dims`, `combine`).
- Writing is refused with a position: `set A[0].address.city = …` → `cannot set a nested field`.
- The sequence's own fields work the same way after `SEQ`.
- A key that isn't a plain name (`first-name`) can't be written in SOL, so hints leave it out.
- Loading doesn't change: the preview fetches the top-level field `address` whole, a replay the whole message.

### Conditions that do what they say

- **Numbers compare by value** in `=`, `!=` and `in`, as they already do in `<` and `>=`: `5`, `5.0` and a JSON `5` are equal.
  This changes results of saved queries that compare numbers for equality: `=` starts to match, and `!=` stops being true
  for equal numbers.
- **Lists of values:** `A[0].plan in ('pro', 'free', $other)`. A single value in brackets is a list of one after `in`.
- **Quoted event names** in patterns: `match A('orders.events')`, also negated and in alternatives.
- **A quote in text** is written twice: `'O''Brien'`.

`docs/sol-specification.md` describes all of Part 2; the UI's highlighting and edit helpers must leave the new forms
intact, and items they disable today because a name or value can't be quoted become available.

## Part 3: field hints

### API

`GET /cassettes/entities/{type}/sol-hints?from=&to=` (both optional, as in the preview; optional `requestId`, cancellable;
`404` for an unknown type):

```
{ sampledPerEvent: 200,
  events: [
    { name: "checkout", sampled: 200, fields: [
      { name: "plan",         kind: "text",   present: 1.0,  distinct: 2, values: [{value: "pro", count: 140}, …] },
      { name: "address.city", kind: "text",   present: 0.92, distinct: 87, values: [] , example: "Zagreb" },
      { name: "amount",       kind: "number", present: 1.0,  distinct: 180, min: 0.5, max: 940, values: [], example: "12.5" },
      { name: "paid_at",      kind: "date",   present: 0.6,  distinct: 120, min: "2026-12-01T…", max: "2026-12-20T…", … },
      { name: "ix_tier",      kind: "text",   indexed: true, present: 0.8, … } ] } ],
  eventsCut: false }
```

- Event names are SOL's: the message type, else the topic.
- Per event: the newest 200 messages in the window, at most 50 events (the most recent ones; `eventsCut` says so) and 100
  fields each. Messages over 256 KiB are skipped, depth is at most 6, only the first element of a list is read (`[0]`).
- `name` is what follows `A[0].`, only names SOL accepts. Payload fields hidden by a built-in one (`name`, `key`, `topic`,
  `offset`…) are left out with everything below them, since SOL returns the built-in value.
- `kind`: `text`, `number`, `boolean`, `date` (every non-null text is an ISO date or date-time), `list`, or `mixed`. Null
  never changes the kind. `date` is only a label: SOL compares it as text.
- `values`: the 10 most common with counts, when the field has at most 50 distinct values in the sample; otherwise an
  `example`. Text over 128 characters is never returned.
- Index fields (`ix_…`) are in the same list with their declared type. Values come from the sampled messages where the index
  reads the message value; otherwise only name and type.
- Runs on two query threads of its own with a 10 s timeout, the wait for one included; never on the timeline's threads or
  the shared connection.

Finding the newest 200 messages of a rare event may read a lot, so it was measured on the fixture data before the endpoint
was built. The target of 2 s cold for a 7-day window is missed: about 2.8 s (0.34 s warm). The planned fallback, sampling
the newest 5000 messages of the window, takes 2.6 s and leaves three of seven events without fields, so there is no
fallback: hints are always sampled per event (`docs/benchmarks/2026-12-21-sol-preview-loading.md`).

### Editor

- **Fields:** after `A[0].` come the fields of the events A can match (from the `match` text; all events when that isn't clear),
  most present first, with kind and how often present. Built-in fields (`dt`, `pace`, `ts`…) stay.
- **Index:** in a condition, picking a field after `A.` writes `A[0].plan`. Inside a function that takes a list (`sum`, `max`,
  `length`…) it stays `A.plan`. Pattern elements that can match several events keep the choice of `[0]` or `[-1]`.
- **Values:** after `A[0].plan =`, `!=` or `in (`, its common values, quoted correctly.
- **Notes, never errors:** "not seen in the N recent checkout messages", and on `A.plan = 'pro'`: "A.plan is a list and never
  equals one value; use A[0].plan" with a fix.
- `$.value.…` is no longer suggested in any SOL editor. The topic and entity SOL panels share this code and keep plain names.
- **Parameters:** when the query compares a parameter with a field (`A[0].plan = $plan`), its input offers that field's
  values, or shows its range. Any value can still be typed.
- Hints load when the editor opens and when the window changes, are kept for 10 minutes (a failure too), and are optional:
  until they are there, or when they fail, names come from the lists used today. A new stream over a type without message
  types opens with placeholders, which the hints' event names replace unless the text was edited, run or saved.

## Order

One plan, three parts, each working on its own: SOL first (hints and parameter values rely on it), then parameters, then
hints.

## Tests

- **SOL:** number equality across types, lists, quoted names and quotes; nested reads, misses, list positions, broadcast in aggregates, refused writes with position, field references
  (only the top-level name is loaded), and nested reads giving the same result from a preview load and a full load.
- **Server:** `params` and `solParams` for every type, exact duration text that parses back, a stream with broken SOL; hints:
  kinds, nulls, dates, ids without values, limits, event names by topic, index fields, a rare event next to a busy one.
- **UI:** panel values reach preview, table, estimate and replay; invalid values; set as default as one undo; parameter from
  the Timing panel; completion after `A[0].`, `A.` in a condition and in a function, values with quotes; hints failing.
- **Every suggested form is parsed and evaluated by the real engine** against an event with that value (as
  `EditorTemplatesTest` does for edits), so the editor can't suggest SOL that doesn't exist or never matches.
- One timing: hints cold and warm on the fixture data, and the preview's first page unchanged.

## Left to the builder

Class layout, exact copy and styling, how the match text is mapped to events, and how a duration is printed as long as it parses
back to the same value.
