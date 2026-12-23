# SOL — Sequence Operations Language Specification

> Extracted from the Motif Analytics documentation (wayback archive, April 2026).
> This spec is the basis for implementing SOL-based sequence search over Joxette cassettes.

---

## Overview

SOL is a domain-specific language for sequence analytics. It enables:

- **Matching** — finding complex event patterns based on order and labelling them (regex-style but for event sequences)
- **Replacing** — transforming sequences by replacing tagged sub-sequences with new events
- **Filtering** — selecting or discarding sequences based on conditions
- **Setting** — computing new dimensions on events or sequences
- **Splitting / Combining** — sessionizing or re-merging sequences

SOL operates on **each sequence independently and in parallel**. There is no cross-sequence aggregation within SOL — that is handled outside (post-query, e.g., in a visualization layer or in SQL after the fact).

---

## Data Model

### Sequences

A **sequence** is an ordered list of events belonging to the same entity (e.g., all Kafka messages for a given `entity_id`). In Joxette, a sequence maps naturally to the messages in an entity cassette for one entity ID, ordered by `(timestamp, recorded_at)`.

### Events

Each event has:
- A **name** (the Kafka topic event type or a field extracted from the message)
- A **timestamp** (`ts`) — the Kafka producer timestamp
- Zero or more **event dimensions** — arbitrary key/value properties extracted from the message

### Sequence Dimensions

Properties that apply to the entire sequence (e.g., `entity_id`, `entity_type`).

### Tags

Labels assigned to one or more consecutive events within a sequence by a MATCH or MATCH SPLIT operation. Tags are the primary mechanism for referencing sub-sequences in subsequent operations.

**Implicit tags** (always available after MATCH):
| Tag | Meaning |
|-----|---------|
| `PREFIX` | Events before the first matched event |
| `SUFFIX` | Events after the last matched event |
| `MATCHED` | All matched events |
| `SEQ` | All events in the sequence |
| `start` | Sequence boundary anchor (before first event) |
| `end` | Sequence boundary anchor (after last event) |

**`after(Tag)`** denotes the events after the tag's last event, up to the end of
the sequence ("from this point on"). It can be used wherever a tag can: in
expressions, `set` targets and `replace`. It is empty after the last event, and
missing (null, nothing set or replaced) when the tag itself is missing. It is
never kept as a tag.

```
match search_page >> * >> checkout
set after(search_page).pace = least(after(search_page).dt, 2s)
```

**`before(Tag)`** is its mirror: the events from the start of the sequence up to
the tag's first event. Everything said of `after(Tag)` holds for it too. It is
empty when the tag starts the sequence; a `replace` that inserts there puts the
new events in front of the tag, not into it.

```
match checkout
replace before(checkout) with null    // start at the checkout
```

### Timing

Two event dims control how a sequence is replayed.

- **`dt`** (delta t, read-only) — the time since the previous event of the
  sequence *as it stands*: `dt[0] = 0s`, `dt[i] = max(0, ts[i] − ts[i−1])`, a
  Duration. The engine recomputes it before the first operation, after every
  operation, and on the final sequence. Removing events never shortens a replay
  ("keep the clock"): the next kept event's `dt` spans the removed ones. An event
  moved before an earlier-timestamped one gets `dt = 0s`.
- **`pace`** — the replay wait before this event, set only by SOL
  (`set Tag.pace = …`). A Duration or a number of milliseconds; negative becomes
  `0s`, `null` unsets it. Any other value is recorded as an unexpected null and
  leaves the dim unchanged. `pace` stays with its event through later operations,
  and a copied event (`replace X with X >> X`) carries its own `pace`.

**Schedule.** `Schedule.of(events, speed)` turns the final events into replay
times, and is the one function both the editor preview and the replay to Kafka
use: each event waits its `pace` when set, else `dt / speed` (`dt` recomputed
from the final order); offsets are the running sum of waits, `total` the last
offset. `speed` must be a positive finite number.

**Replay to Kafka.** `POST /v1/streams/{id}/replay-to-topic?speed=` replays a
named stream: per entity session, the bound program runs over the loaded events,
`Schedule.of(final events, speed)` times all of them as the preview does
(synthetic events from `replace` included, so a `pace` set on one still delays
what follows), and only the events that map back to a recorded message are sent,
each at its offset in that schedule. A `pace` is not scaled by
`speed`. In a type-wide replay each session starts at its first event's distance
from the earliest session start in the window (so the first message goes out at
once), divided by `speed`; sessions interleave by send time. Only rows of the
stream's `source.messageTypes` count, for session starts and the estimate's
counts as for the loaded sequences. With
`transforms.restamp`, a sent message's timestamp is the replay's wall-clock start
plus its scheduled offset. Bad `params` are `400 ERR_SOL_PARAM`.

Copies made by `replace` are separate events: setting a dim on one copy doesn't
change the other.

```
match A(a) >> B(b) >> C(c)
replace C with C >> A     // copy A after C
replace A with null       // remove the original: order b, c, a; a.dt = 0s
```

### Reserved dims

`name`, `ts`, `topic`, `partition`, `offset`, `recorded_at`, `key`,
`entity_id`, `message_type`, `dt` and `pace` are reserved: in Joxette they always
win over a payload field of the same name.

### Nested fields

After a field, `.name` reads a key of an object and `[n]` a position in a list (0-based, negative from the end), as deep as
needed, wherever an expression can stand:

```
A[0].address.city
A[-1].items[-1].sku
filter max(A.price.amount) > 100     // no index on the tag: one value per event
SEQ.address.city                     // the sequence's own field when it has one, else one value per event
```

- **Misses are null:** a missing key, a position outside the list, or a step into something that isn't an object or list
  (`A[0].plan.x` on a text). With an index on the tag, all but a key missing from an object are also recorded as unexpected
  nulls; in a list with one value per event a miss is just a null element.
- **Read-only:** `set A[0].address.city = …`, and the same in `replace … dims`, fails to parse with
  `cannot set a nested field`, at the first step below the field. Set the whole field, or a new one.
- In `combine`, read them through `SEQ` (`combine top = max(SEQ.address.geo.lat)`): tags no longer exist there.
- A position is one integer literal; slices (`items[0:2]`) exist only on tags.
- A key that isn't a plain name (`first-name`) can't be written; a parameter isn't one (`A[0].address.$c` fails to parse).
- **Loading:** a query references the top-level field (`address`), which the preview loads whole.

### Index fields

Fields of the metadata index (`docs/metadata-index.md`, `/v1/topics/{topic}/index`) are available as event dims named
`ix_<name>`, where `<name>` is the indexed field's configured name (for example `Fix.ix_marketSetFixtureId`,
`filter 1 in SEQ.ix_retry`). `GET /v1/cassettes/entities/{type}/sol-fields` lists the names a type's source topics define,
with their types, for editor completion.

- **Precedence** on one event: reserved dims above, then `ix_` dims, then payload top-level keys. A payload key that is
  literally named `ix_foo` loses to an index field `foo`.
- **Absent when undefined:** an `ix_` name that none of the type's source topics defines, or a topic that doesn't define
  it, is an absent dim (null) on that event, never an error. Using a field in the query does not make the query depend on
  the topic setup beyond that.
- **Exactness:** the value is what `com.joxette.index.FieldExtractor` computes from the record. Rows whose stored
  metadata has a compatible stamp read it from the index; every other row (older stamp, nothing indexed, table without
  VARIANT `metadata`, `joxette.index.read-enabled=false`) computes it from the record, so the answer never depends on the
  index (`MetadataIndexReadExactnessTest`). Only the speed differs.
- **Narrow loads:** the preview loads only the payload keys and `ix_` fields the query references. A payload that is not
  valid JSON for DuckDB's reader but is for the Java parser (`NaN`/`Infinity`, trailing commas) is read the same way on both
  paths. Three cases still differ between the preview's narrow load and the full load the replay and the example rows use:
  - a payload with duplicate keys (DuckDB keeps the first, the full parse the last);
  - a payload key literally named `ix_<name>` when no index field `<name>` exists: the narrow load treats every `ix_`
    reference as an index field and doesn't load that key, so the preview's counts see the dim as absent, while the
    replay and the example rows see the payload key;
  - lower-case `nan`, `inf` or `infinity`, or `-NaN`, in a key the query does not read: the narrow load (DuckDB's reader)
    accepts the payload and keeps the keys the query reads, the full parse rejects the whole payload, so the preview's
    counts can differ from what the replay matches.

---

## Operations

Operations are chained in order. Each operation transforms the sequence (or its tags/dimensions) and passes it to the next.

### MATCH

Evaluates a match pattern on each sequence and assigns tags to matching sub-sequences.

```
match <match pattern>
  {if <match condition>}
```

Only the **first** occurrence is matched. For all occurrences, use `match split`.

#### Pattern Elements

| Syntax | Meaning |
|--------|---------|
| `event_name` | Match a single event with that name |
| `Tag(event_name)` | Match an event and label it `Tag` |
| `Tag(event1 \| event2)` | Match any of the listed events |
| `Tag(^event1, event2)` | Match any event NOT in the exclusion list |
| `'orders.events'`, `Tag('orders.events' \| b)` | An event name in quotes, wherever one can stand in a pattern |
| `p1 >> p2` | `p1` followed immediately (consecutively) by `p2` |
| `p1 >> * >> p2` | `p1` followed by any events then `p2` (wildcard) |
| `start` | Sequence start anchor |
| `end` | Sequence end anchor |

An event name that isn't a plain word, such as a topic with dots, is written in
quotes: `match A('orders.events')`, `match A(^'x.y')`. A quote inside it is
written twice. `'start'` and `'end'` in quotes are event names, not anchors.
The name of a new event in `replace` is quoted the same way:
`replace A with B('x.y')` adds an event that `match C('x.y')` finds.

A tag with an empty event list, `Tag()`, is a **named wildcard**: it matches any
event and keeps the span, so `Wander()*` names the events between two steps.

#### Quantifiers

Quantifiers follow the tag or event name:

| Quantifier | Meaning |
|-----------|---------|
| `+` | One or more |
| `*` | Zero or more (optional) |
| `?` | Zero or one (optional) |
| `{n}` | Exactly n |
| `{n,}` | At least n |
| `{,m}` | At most m |
| `{n,m}` | Between n and m |

#### Source positions and element spans

Every parsed pattern element carries its source range (character offsets into
the query text, end exclusive), quantifier included. After running, the result
reports which events each element of the **last** match operation took
(`matchOperation` = that operation's index, `elementSpans` = `(element, from,
to)` per element, anchors included, a `*` that took nothing as `from == to`).
Spans index the **final** sequence: a later `replace` remaps them like tags
(a bound inside the replaced range snaps to its edges), and a `combine` leaves
them empty. For `match split` the spans are those of the first **surviving**
occurrence (the first one whose sub-sequence is still there after every later
operation), as indices into the final, merged sequence; they are kept through
`combine`. Split spans are not remapped: a `replace` that changes an
occurrence's sub-sequence drops that occurrence's spans (no tags rather than
wrong ones), so the spans come from the next surviving occurrence, or are empty.
Every surviving occurrence's spans are reported (`occurrenceSpans`), and the
pieces of the last surviving split (`pieces`: the run before a match together
with the match, the tail its own piece). Editors use them to map a segment
on screen back to the pattern element that produced it.

#### Matching Algorithm

- Left-to-right, event-by-event.
- Priority at each event: start next tag > extend current tag > finalize without consuming event.
- Backtracking on mismatch (worst-case O(n²) for pathological patterns).
- **Middle tags**: lazy (prefer jumping to next tag early).
- **Edge tags**: greedy (prefer extending).
- Optional tags (`?`, `*`, `{,m}`): preferred over zero-match when ambiguous.

#### IF Condition

Same expression syntax as FILTER. Commonly used for time constraints:

```
match event1 >> * >> event2
  if duration(event1, event2) < 5min
```

"Until" conditions are evaluated efficiently at tag boundaries.

#### Tag Indexing (Array Slicing)

Tags act as arrays of matched events. Python-style slicing:

| Syntax | Meaning |
|--------|---------|
| `Tag[0]` | First event |
| `Tag[-1]` | Last event |
| `Tag[2:-2]` | Slice, excluding first 2 and last 2 |
| `Tag.dim_name` | Broadcast: list of `dim_name` values for all events in Tag |
| `position(Tag)` | Index of Tag's first event within the full sequence |

Indexes, slice bounds and quantifier bounds (`{n}`, `{n,m}`) are integer literals; an index or slice bound may be negative (counted from the end), a quantifier bound may not. Anything else (`Tag[x]`, `Tag[]`, `Tag[1.5]`, an out-of-range number) is a parse error (`400 ERR_SOL_PARSE` with its position), as is an integer literal outside the 64-bit range.

#### Examples

```
// Simple event match
match purchase

// Consecutive events
match product_page >> purchase

// With wildcard (any events between)
match search >> * >> purchase

// Named tags
match ViewProducts(product_page)+ >> Buy(purchase)

// Exclude events (any page except home_page before conversion)
match search_page >> (^home_page)* >> Conversion(purchase_movie | rent_movie)

// Anchored
match start >> Login(login) >> * >> Logout(logout) >> end

// Time-constrained
match Before()* >> event1
  if duration(Before, event1) <= 1h
```

---

### MATCH SPLIT

Identical to MATCH but finds **all non-overlapping occurrences** and cuts the sequence around them: the events before a
match are one sub-sequence, the matched events another, and the events after the last match a third. A result's **piece**
is the events up to and including a match; the events after the last match are a piece of their own.

```
match split <match pattern>
  {if <match condition>}
```

After splitting:
- Each sub-sequence is processed independently.
- Auto-added sequence dimensions: `split_index` (0-based), `split_count` (total splits).
- A match and the events before it share a `split_index`, the first pair 0; the events after the last match get `split_count`.
- In the `if` condition, `PREFIX` and `SUFFIX` are all events of the sequence before and after the candidate match.
- Workflow: find first match → continue from event after match → repeat.
- `MATCHED` (and a result's `matched` flag) for a split: a `match split` sets no
  `MATCHED` tag on its sub-sequences; the sequence counts as matched when at
  least one occurrence survives **every later operation** (a `filter` that drops
  every matched sub-sequence leaves it unmatched; `combine` keeps it matched). A
  `replace` that rewrites an occurrence keeps it matched but drops its element
  spans. A plain `match`, by contrast, reports matched right after the match.

#### Examples

```
// Cut at every occurrence of event1: each piece but the last ends with one
match split event1

// Sessionization: pieces end where the next event comes more than 1 hour later.
// The match is the last event before the gap, so the condition reads SUFFIX[0]
match split E()
  if SUFFIX[0].dt > 1h

// Split on every event (one sub-sequence per event)
match split Event()

// Split by name pattern (index the tag: an index-less `Event.name` is a list,
// and a list is not a boolean, so the condition would never hold)
match split Event()
  if Event[0].name like '%checkout%'
```

---

### FILTER

Retains only sequences (or sub-sequences after split) matching the condition.

```
filter <boolean expression>
filter MATCHED            // keep only sequences where MATCH succeeded
filter not MATCHED        // keep sequences where MATCH did not succeed
```

#### Examples

```
filter MATCHED
filter SEQ[0].ts >= '2024-01-01'
filter length(SEQ) > 3
filter duration(event1, event2) < 10min
```

---

### SET

Creates or updates event dimensions or sequence dimensions.

```
set <sequence_dim> = <expression>
set <tag>.event_dim = <expression>
set <tag>[n:m].event_dim = <expression>
```

A `<tag>.event_dim` target sets the dim on every event of the tag, and a sliced
target on the events of the slice. A list value (from a tag broadcast) is
assigned element by element. A target on a tag that doesn't exist does nothing.

**Read-only dims.** `name`, `ts`, `topic`, `partition`, `offset` and `dt` cannot
be written on events (`set` or `replace … dims`); the query fails to parse with
`cannot set read-only dimension '<dim>'`. `topic`/`partition`/`offset` identify
the recorded message, and `dt` is computed by the engine (see Timing). A
*sequence* dim of the same name (`set topic = …`, no dot) is allowed.

#### Examples

```
// Sequence-level computed dimension
set duration_1_to_2 = duration(event1, event2)

// Copy dimension from one tag to another
set event2.user_id = event1.user_id

// Compute time-since-last for all events except the first
set SEQ[1:].time_since_prev = SEQ[1:].ts - SEQ[:-1].ts

// Aggregation into a sequence dimension
set total_amount = sum(SEQ.amount)

// String manipulation
set SEQ.label = concat(SEQ.category, '_', SEQ.action)
```

---

### REPLACE

Replaces a single tag with a new subsequence of events.

```
replace <old_tag_name> with <replace pattern>
  {dims <dimension assignments>}
```

#### Replace Pattern Elements

| Syntax | Meaning |
|--------|---------|
| `NewTag(new_event_name)` | Insert a new event |
| `NewTag(@OldTag)` | Copy events from OldTag |
| `OldTag` | Shorthand for `OldTag(@OldTag)` (keep in place) |
| `OldTag[0]`, `NewTag(@OldTag[-1])` | Copy one event of OldTag; a negative index counts from the tag's end |
| `OldTag[1:]`, `NewTag(@OldTag[:-1])` | Copy a slice of OldTag |
| `null` | Remove the tag's events entirely |

An index or slice reaching outside the tag gives no events there. As after any `replace`, the replaced tag
then names the replacement. `match split` leaves no tags, so these work after a plain `match`.

A new event is tagged by its name in the pattern, a bare `(new_event)` by the event's, unless the match already has a
tag of that name: `replace A with A >> Wait(pause)` followed by `set Wait.pace = 30s` works.

`dims` are written on the replacement. A value for a dim on events reads what was replaced (`sum(A.value)` below is over
the old `A`), a value for a dim of the whole sequence reads the result (`dims kept = length(SEQ)`).

After `match split`, a later `match` runs on every piece and leaves each piece its own tags: `set`, `replace` and `filter`
use the tags of the piece they work on, and do nothing with a tag in a piece that didn't match. The query matched when any
piece did; the tags and element spans in the result are those of the last piece that did.

New events get `ts` set to the first event's `ts` unless explicitly overridden in `dims`.

#### Examples

```
// Remove matched events
replace Tag with null

// Insert a new event after Tag
replace Tag with Tag >> (new_event)

// Merge multiple matched events into one
match A+
replace A with (single_event) dims single_event.value = sum(A.value)

// Reorder two events
match event1 >> event2
replace MATCHED with event2 >> event1

// Keep only the last event of the first run of consecutive duplicates
match A(event){2,}
replace A with A[-1]
```

---

### COLLAPSE

Of every run of consecutive events of one name, keeps the first and removes the rest. Joxette's own operation, not part of Motif's SOL.

```
collapse <event_name>
collapse '<event_name>'
```

- The name may be quoted, and must be when it isn't a plain identifier (`collapse 'orders.events'`) or is an operation keyword (`collapse 'filter'`). It is compared as in a pattern: case matters.
- Tags and element spans stay on their events: a tag that loses some shrinks, one that loses all is empty, as after `replace X with null`.
- The clock is kept: the next remaining event waits for the removed ones.
- After `match split` it works within each piece; after `combine` over the whole sequence.
- `matched` doesn't change.
- `collapse` still works as the name of an event, tag, field, parameter or `combine` dimension.

#### Example

```
// home >> search >> search >> search >> checkout  becomes  home >> search >> checkout
collapse search
```

---

### COMBINE

Merges sub-sequences created by `match split` back into a single sequence.

```
combine
  {<merged_dim> = <aggregation_expression>, ...}
```

- Only merges sub-sequences from the **last** split operation.
- Multiple `combine` calls unwind prior splits in reverse order.
- Sequence dimensions that are identical across all sub-sequences are automatically preserved.
- All existing tags are removed after combine.

#### Examples

```
// Count how many times event occurred
match split E(event)
combine count_event = if('event' in SEQ.name, SEQ.split_count, 0)
```

---

## Parameters

A SOL text can declare named parameters at the top, each with a literal default,
and reference them as `$name` in any expression:

```
param cap = 2s
param min_events = 3
match search_page >> Wander()* >> checkout
filter length(Wander) >= $min_events
set Wander.pace = least(Wander.dt, $cap)
```

The default's type is the parameter's type: duration, integer, number, string or
boolean (a leading `-` negates a number or duration). The query fails to parse
on an unknown `$name`, a duplicate `param`, a `param` after the first operation,
or a default that isn't a literal.

A caller binds values before running (`SolParser.parseProgram(q).bind(values)`;
`SolParser.parse(q)` binds the defaults). An override must match the declared type:

| Declared | Accepted override |
|---|---|
| duration | a duration, or a string in SOL duration syntax (`"500ms"`, `"2min"`) |
| integer | an integer |
| number | any number |
| string | a string |
| boolean | a boolean |

An unknown name or a value of another type is rejected (`SolParamException`).

## Functions & Operators Reference

### Logical

| Operator | Description |
|----------|-------------|
| `a and b` | Boolean AND |
| `a or b` | Boolean OR |
| `not a` | Boolean NOT |

### Relational

| Operator | Description |
|----------|-------------|
| `=, !=, <, >, <=, >=` | Standard comparisons. Numbers compare by value. `<, >, <=, >=` broadcast over a tag's values (see Mathematical) |
| `v between a and b` | Range test (inclusive) |
| `v in array` | Array membership (`'checkout' in SEQ.name`) |
| `v in (a, b, …)` | `v` equals one of the listed values |

**Number equality.** `=`, `!=` and `in` compare two numbers by their exact value, whatever their type: `5`, `5.0` and a
JSON `5` are equal, and 2^53 + 1 is not 2^53. A number never equals a text (`5 = '5'` is false). This
holds for single values: numbers inside two compared lists still compare by type as well. Number equality changed on
2026-12-22: before, numbers of different types were never equal, so for a JSON `5` `A[0].n = 5` was false and
`A[0].n != 5` true. A saved query that compares numbers with `=`, `!=` or `in` can give other results since
then.

**Lists.** After `in`, brackets hold one or more values separated by commas, each any expression:
`A[0].plan in ('pro', 'free', $other)`. A single value is a list of one, unless it is an array itself: `v in (SEQ.name)`
is `v in SEQ.name`. A null in a list of several values matches nothing; `v in (null)` and a null `v` give null. Lists
exist only after `in`.

### Tag / Array

| Syntax | Description |
|--------|-------------|
| `Tag[n]` | Single element at index n (0-based, negative from end) |
| `Tag[n:m]` | Slice |
| `Tag.dim` | Broadcast dimension across all events in tag |
| `Tag[n].dim.key`, `Tag[n].dim[i]` | Value inside an object or list (see Nested fields) |
| `position(Tag)` | Index of Tag's first event within SEQ |

### String

Text is written in single quotes; a quote inside it is written twice (`'O''Brien'`), and `''` is the empty text. A quote
that is never closed is a parse error at that quote.

| Function | Description |
|----------|-------------|
| `s like 'pat'` | SQL LIKE (`%` = any chars, `_` = single char) |
| `s similar to 'regex'` | Regex match (ECMA/JavaScript rules) |
| `concat(s1, s2, ...)` | Concatenation |
| `strlen(s)` | String length |
| `edit_distance(s1, s2)` | Levenshtein distance |
| `regex_count(s, pat)` | Count regex matches |
| `regex_substr(s, pat)` | Extract first match |
| `regex_replace(s, pat, repl)` | Replace all matches |
| `lower(s)` | Lowercase |
| `upper(s)` | Uppercase |

### Mathematical

| Function/Op | Description |
|-------------|-------------|
| `+, -, *, /, ^` | Arithmetic |
| `abs(v)` | Absolute value (scalar or array) |
| `is_nan(v)` | True when `v` is NaN, or a string spelling NaN in any case (`nan`, `NaN`, `-NaN`). False for other values, null stays null, element-wise on arrays |
| `is_inf(v)` | True when `v` is positive or negative infinity, or a string spelling it in any case (`inf`, `Infinity`, `-INF`, `+infinity`). Same rules as `is_nan` |
| `ceiling(v)` | Ceiling |
| `floor(v)` | Floor |
| `round(v)` | Round |
| `log(v)` | Log base 10 |
| `rand(max?)` | Random float 0.0–1.0 |
| `least(a, b)` / `greatest(a, b)` | Smaller / larger of two values of one kind (numbers, durations, timestamps), element-wise. Not the same as the `min`/`max` aggregates over one array |

`is_nan`/`is_inf` exist because comparisons can't find these values: SOL has no way to write NaN or infinity, so there is nothing to compare with. They see what the payload parser produced: a bare `NaN`, `Infinity` or `-Infinity` becomes a number, a quoted `"nan"` stays a string, and both are found. A bare lower-case `nan` or `inf` makes the whole payload unreadable to the parser, so the event has only `value_raw` and no field to test.

**Broadcasting.** When an operand is a tag's per-event values (`X.dt`), the
operator applies to each event: list ∘ scalar, scalar ∘ list, or two lists of
the same length. A null element gives a null element. Two lists of different
lengths give null, recorded as `length mismatch`. So
`set X.pace = least(X.dt, 2s)` and `set X.pace = X.dt / 10` set each event.

**Types.**

| Left | Op | Right | Result |
|---|---|---|---|
| Duration | `+ -` | Duration | Duration |
| Duration | `* /` | number | Duration |
| number | `*` | Duration | Duration |
| Duration | `/` | Duration | number (ratio) |
| number | `+ - * / ^` | number | number |
| timestamp | `-` | timestamp | Duration |
| timestamp | `+ -` | Duration | timestamp |

Any other combination (a string, `2s + 1`) is null, recorded as an unexpected
null whose reason starts with `type error:`. Division by zero is null too.

### Aggregations (operate on arrays / tags)

| Function | Description |
|----------|-------------|
| `all(arr)` | True if all elements non-null |
| `any(arr)` | True if any element non-null |
| `min(arr)` | Minimum |
| `max(arr)` | Maximum |
| `avg(arr)` | Average (nulls included as 0) |
| `sum(arr)` | Sum |
| `length(arr)` | Count of elements |
| `unique(arr)` | Deduplicated array |

### Conditional

| Function | Description |
|----------|-------------|
| `if(cond, true_val, false_val)` | Ternary / conditional expression |
| `coalesce(v1, v2, ...)` | First non-null value |

### Array Utilities

| Function | Description |
|----------|-------------|
| `array_extract(arr, i)` | Element at 0-based index i |
| `array_position(arr, item)` | 0-based index of item in arr |
| `array_remove(arr, item)` | Remove all occurrences of item |
| `array_to_string(arr, delim)` | Join to delimited string |
| `flatten(arr)` | Flatten nested array |

### Time & Duration

Duration literals: `5.5s`, `10min`, `1h`, `7d`, `52w` (units `ms`, `s`, `min`, `h`, `d`, `w`)

| Function | Description |
|----------|-------------|
| `duration(tag1, tag2)` | Shorthand: `tag2[0].ts - tag1[0].ts` |
| `now()` | Current timestamp |
| `date(ts)` | Returns `YYYY-MM-DD` string |
| `time(ts)` | Returns `HH:MM:SS.XXX` string |
| `datetime(ts)` | Returns `YYYY-MM-DD HH:MM:SS.XXX` string |
| `datepart(part, ts)` | Extract part: `year`, `quarter`, `month`, `month_name`, `day`, `dayofyear`, `week`, `weekday`, `weekday_name`, `hour`, `minute`, `second`, `millisecond` |
| `time_bucket(granularity, ts)` | Truncate to granularity: `ms`, `s`, `m`, `h`, `d`, `w`, `month`, `q`, `y` |

### Geospatial

Points: `[longitude, latitude]` (WGS84). Bounding boxes: `[sw_lon, sw_lat, ne_lon, ne_lat]`.

| Function | Description |
|----------|-------------|
| `geo_area(bbox)` | Area in km² |
| `geo_centroid(bbox)` | Centroid point |
| `geo_contains(point, bbox)` | Is point within bbox? |
| `geo_distance(p1, p2)` | Distance in km |
| `geo_intersection(bbox1, bbox2)` | Intersection bounding box |
| `geo_overlap(bbox1, bbox2)` | Overlap proportion (0–1) |

### Type Casting

```
cast(<value> AS <type>)
```

Types: `number`, `string`, `boolean`, `timestamp`, `duration`

---

## Error Handling — "Show Must Go On"

Rather than throwing runtime errors, SOL casts uncomputable expressions to `null` and records them as **unexpected nulls**. Queries always complete.

Four sources of unexpected nulls:
1. Referencing a non-existent tag or dimension name
2. Operations on incompatible types
3. Operations on tagged event arrays of different sizes
4. Referencing a non-existent tag index

---

## Mapping to Joxette

| SOL concept | Joxette equivalent |
|-------------|-------------------|
| Sequence | Entity cassette for one `entity_id`, ordered by `(timestamp, recorded_at)` |
| Event | A Kafka message in the entity cassette |
| Event name | Typically the Kafka topic name, or a field extracted from the message value |
| `ts` dimension | `timestamp` column (Kafka producer timestamp) |
| `recorded_at` dimension | `recorded_at` column (ingestion time) |
| Sequence dimension | `entity_id`, `entity_type`, `entity_bucket` |
| Event dimension | Any field from the message `value` JSON |
| General cassette | No natural sequence grouping; SOL applies after grouping by `(partition, offset)` run |

**Reserved dims win.** The adapter merges the decoded value's top-level fields
into event dims, except fields named like a reserved dim (`name`, `ts`, `topic`,
`partition`, `offset`, `recorded_at`, `key`, `entity_id`, `message_type`, `dt`,
`pace`): a payload `offset` or `pace` never replaces the record's position or
changes replay timing.

**Events back to records.** After the pipeline, each event maps back to its
record by `(topic, partition, offset)`:
- a copied event is sent once per copy, so `replace X with X >> X` sends X's
  messages twice;
- a move is `replace Y with Y >> X` followed by `replace X with null`, in that
  order (X's tag still points at the original until it is removed); the record
  is sent at its new position;
- synthetic events (`replace X with N(new_event)`) have no record and are not sent.

### Implementation Approach for Joxette

1. **Query layer**: Translate a SOL query into a plan that:
   - Fetches the ordered event list for one or more entity IDs from DuckLake
   - Executes MATCH / FILTER / SET / REPLACE / COMBINE operations in memory (per sequence)
   - Returns the transformed sequences (with tags and computed dimensions) to the caller

2. **DuckDB integration**: Where possible, push time-range and partition filters down to DuckLake SQL before loading events into the SOL engine. SOL itself operates in-memory over the loaded sequence.

3. **Parallelism**: Each entity sequence is independent — run SOL over multiple entity IDs concurrently using Jox structured concurrency.

4. **Streaming output**: After SOL evaluation, stream matched/transformed events back over SSE or NDJSON using the existing `CassetteController` streaming infrastructure.

---

## Editor edits

The replay-stream editor (`ui/src/components/sol-editor/solEdits.ts`) changes behaviour only by editing the query text, and writes these lines: "Only sessions with `<event>`" appends `filter '<event>' in SEQ.name` (SOL has no `==`); "Exclude this entity" appends `filter SEQ.entity_id != '<id>'`; a new stream starts with `filter MATCHED`. Timing appends `set X.pace = 0s` (cut), `set X.pace = least(X.dt, 2s)` (cap), `set X.pace = 2s` (fixed) or `set X.pace = X.dt / 10` (speed up), with `after(X)` in place of `X` for "from here on"; "Don't replay the prefix" and "Remove" write `replace PREFIX with null` and `replace X with null`. The engine only tags named elements, so an action on an unnamed element names it in the same edit first: `*` becomes `Gap1()*`, `ev` becomes `Ev(ev)`. Durations are written in the largest exact unit (`1d`, `2h`, `2min`, `2s`, `1.5s`). An event name that isn't a plain name is written in quotes (`match 'orders.events'`), and a quote inside a name or value is written twice (`'it''s'`), so any name or id can be used.

With "Use a parameter", a cap or fixed wait writes two changes in one edit: `param cap = 2s` below the last `param` line (or as the first line), and `$cap` in place of the duration (`set X.pace = least(X.dt, $cap)`). "Set as default" in the Parameters panel changes only the literals of the `param` lines. See `docs/stream-timeline.md`, "Parameters".

A recipe picked in an element menu appends the lines of its template (below), naming the steps it refers to in the same edit (`ev` becomes `Ev(ev)`). "Remove repeats of `<event>`" appends `collapse <event>`; "Start at" and "Stop after" a step append `replace before(Tag) with null` and `replace after(Tag) with null`. See `docs/stream-timeline.md`, "Recipes".

## Recipe templates

A recipe is a SOL snippet with typed placeholders, saved instance-wide (`/v1/sol-recipes`). The syntax is `{{name:type}}` (double braces, because `{n,m}` is a quantifier). A name used twice is one placeholder (and must keep one type). Before saving, the server substitutes a sample for each placeholder and parses the result; a parse error is `400 ERR_SOL_PARSE` with a `position` in the substituted text.

| Type | Sample | How the editor fills it |
|---|---|---|
| `tag` | `X` | `target` is the clicked step; any other name is a choice of the steps before it |
| `event` | `x` | the clicked event, quoted where SOL needs it |
| `field` | `f` | typed, with the fields of the step's events as suggestions |
| `operator` | `=` | one of `=`, `!=`, `>`, `>=`, `<`, `<=` |
| `value` | `'v'` | typed; a number or boolean when the field hints say the field is one, else a quoted text |
| `duration` | `1s` | a duration |
| `number` | `1` | a number |
| `string` | `'s'` | a text, quoted |

`appliesTo` says where a recipe is offered: `chip, tag, gap, prefix, suffix, row, run` (the editor has no run menu yet).

Built-ins (read-only). None names an entity type, event or field:

| Id | Label | Template | `appliesTo` |
|---|---|---|---|
| `builtin-keep-where` | Keep only entities where… | `filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}` | `tag` |
| `builtin-start-at` | Start at this step | `replace before({{target:tag}}) with null` | `tag` |
| `builtin-stop-after` | Stop after this step | `replace after({{target:tag}}) with null` | `tag` |
| `builtin-duration` | Keep only slow or fast matches… | `filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}` | `tag` |
| `builtin-remove-repeats` | Remove repeats of this event | `collapse {{event:event}}` | `chip` |

## Quick Reference Examples

```sol
// How many times did checkout happen per user?
match split E(checkout)
combine checkout_count = if('checkout' in SEQ.name, SEQ.split_count, 0)

// Find sessions: pieces end where the next event comes more than 30 min later
match split E()
  if SUFFIX[0].dt > 30min

// All sequences where a purchase followed a search within 5 minutes
match Search(search) >> * >> Buy(purchase)
  if duration(Search, Buy) < 5min
filter MATCHED

// Compute time between first login and first purchase
match Login(login) >> * >> FirstPurchase(purchase)
set time_to_purchase = duration(Login, FirstPurchase)
filter MATCHED

// Remove duplicate consecutive events (keep first of each run)
collapse event

// Keep only sequences that contain event X but NOT event Y
match start >> (^event_y)* >> event_x >> * >> end
filter MATCHED

// Tag events with time since previous event
set SEQ[1:].gap = SEQ[1:].ts - SEQ[:-1].ts
```
