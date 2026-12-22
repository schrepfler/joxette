# Table tab: group sequences by a field — design

Gap 7 of the Motif gap analysis (`docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`).

## Why

Examples, Paths and Barcode show individual sequences and their shape. None answers "how do the sequences differ
by X": which plan converts, which last step leads to a failure, which source has the long waits. Motif's Table tab
does this by grouping on a field the query computed, and its outcome and opportunity analyses are built on it.

## Goals

1. A fourth result tab, **Table**: one row per value of a chosen field, with counts, share matched and durations.
2. Any field the query sets on the sequence can be the group, e.g. `set plan = SEQ[0].plan`.
3. After `match split` the counted unit is the piece, as in Motif, so per-occurrence questions work.
4. Changing the group or the measure answers from scans already made, without reading the lake again.
5. It always says how much of the data the numbers cover.

```
 [Examples] [Paths] [Barcode] [Table]          Group by [plan ▾]   Measure [amount ▾]

  plan          Sequences   Share   Matched   Median recorded   Median replayed   Sum amount   Avg amount
  All                 500    100%       42%           2h 10m             3m 05s       51,200        120.5
  pro                 310     62%       55%           1h 48m             2m 51s       40,100        133.7
  free                170     34%       21%           3h 02m             4m 10s       11,100         89.5
  (none)               20      4%        0%              12s                12s            —            —

  Scanned 500 of 12,340 sequences, in ID order · 3 left out by the query         [Scan 500 more]
```

Non-goals: grouping by two fields; listing a group's sequences on click (natural follow-up); CSV; charts;
formula columns; saving the table with the stream; any change to matching or replay.

Anti-goal: a number that looks like it covers everything when it covers the first N sequences.

## Approaches

The user picked a grouped summary over a one-row-per-sequence list. Ways to build the summary:

- **A. Keep each scanned unit's fields in the page partials, group when merging (picked).** The preview already
  scans pages of 100 entities into cached `SolScanPartial`s. Adding the units' fields and times means the table
  reuses what Examples scanned, and a new group or measure is a re-merge. Costs some cache memory.
- **B. Put the group and measure in the request and cache grouped partials.** Smallest cache, but every change of
  group rescans, and medians can't be merged from grouped partials anyway.
- **C. Group in the browser from the loaded example rows.** No server work, but it covers only the loaded rows,
  which by default are the matched ones, so "share matched" would be meaningless.

## Behaviour

### The unit

- One unit per entry of `SolResult.pieces()`: a piece where a split survives, otherwise the whole sequence.
- A sequence that a `filter` removed is not counted in any row. The footer counts the entities that ended with no
  units ("N left out by the query").
- A sequence that no filter removed but that has no events left (`replace SEQ with …` on a sequence without the
  pattern) is still a unit: it keeps its fields and its matched flag, and has no times, so it is left out of the
  medians. A median over no times is `—`. Without this, the stock recipe "Explore before or after a specific event"
  would drop every unmatched sequence and show Matched 100 %.
- After a split, a piece without events is not counted.
- `unit` is `piece` when the program has a `match split` with no `combine` after it, else `sequence`. It sets the
  column name and which time rule applies (below). A dim test won't do: `split_count` survives a `combine`.
- With pieces, the events after the last match are their own, unmatched piece. That is how the engine splits, and
  Dividers and Rows already show it.

### `filter MATCHED` doesn't remove rows from the table

New streams end with `filter MATCHED`. Followed literally, the table would hold only matched sequences: Matched 100 %
in every group and Share over converters only, which is the anti-goal. So the table runs the program without a
`filter MATCHED` that comes after the last match operation, when that operation is a plain `match`. The removed
sequences count as unmatched and keep the fields the query sets.

- Only the bare condition `MATCHED` is skipped. Every other filter narrows the table (`filter length(SEQ) > 3`), and
  so does a `filter MATCHED` before the last match: it says which sequences the last match is asked about.
- After `match split` it is not skipped. A split sets no `MATCHED` tag, so today `filter MATCHED` there removes
  everything; the table shows that as Examples does.
- The footer says `includes N sequences removed by filter MATCHED`, N being the units that filter would have
  removed; it says nothing when N is 0.
- Examples, Paths, Barcode, the model panel and replay keep following the filter. The table's units need a second
  engine run for the sequences the filter removed; the events are already in memory.

### Matched, per unit

`SolResult.Piece` gains `boolean matched`: some engine sequence inside the piece matched in the last `match` /
`match split`. The engine marks each matching sequence with a hidden `#` dim (like `OCCURRED_DIM`), clears the
marks at every match operation, and ORs them when joining a run with its match. A whole unsplit sequence reports
`SolResult.matched()`. `SolResult.matched()` itself doesn't change. Without a match operation the Matched column is
hidden.

### Fields

- A unit's fields are `fieldsOf(piece.dims())` as Examples shows them: no `entity_id`, no `#` keys.
- Durations are kept as numbers (milliseconds) with kind `duration`, so they can be measured; Examples is unchanged.
- Any other value groups by its text. Lists therefore group by the whole list (`[pro, pro]`).
- `1` and `1.0` are the same group. `null` and an unset field are both `(none)`; the string `"null"` is not.
- Text longer than 500 characters is cut to 500 plus `…` when scanned; values equal up to there share a group.

### Group by

- Choices: every field seen in the scanned units, plus **Matched** (yes / no) when the query has a match.
- Default: the first sequence field the query sets (`set name = …` without a tag) that some unit has and that isn't a
  duration, else Matched, else the first duration field, else the single All row. Durations differ for almost every
  sequence, so they make a poor first group; a duration group is labelled with its exact value, never rounded. Fields made by `combine` can be chosen but are never the default, because the parser doesn't keep their order.
- A chosen field the units don't have gives one `(none)` row, not an error: the query is being edited.
- With no fields to choose, a line under the picker says:
  `To group by an event field, add for example: set plan = SEQ[0].plan`

### Columns

| Column | Per group |
|---|---|
| the group | value, `yes`/`no` for Matched |
| Sequences / Pieces | units |
| Share | units ÷ all counted units |
| Matched | matched units ÷ the group's units |
| Median recorded | nearest-rank median, as the model panel uses |
| Median replayed | the same, at the editor's speed |
| Sum, Average | of the measure field, over units where it has a number; `—` when none has |

- Times of a `sequence` unit are the ones Examples shows for it (`originalTotalMs`, `replayedTotalMs`).
- A `piece` unit's recorded time runs from its first to its last event that maps to a record (0 with fewer than two); its
  replayed time is the schedule offset of its last event minus that of its first.
- Measure choices are the number and duration fields, default none. Sum is shown for durations too.
- **All** is pinned first. Groups come by units descending, then by value; a click on a header sorts them.
- At most 200 groups are returned. The rest become one pinned last row, `Other (N values)`, calculated from the
  units themselves, so its medians are exact. When it is present a note says sorting covers the 200 largest groups.

### How much is scanned

- The tab starts at 500 entities. **Scan 500 more** raises it, up to the existing 5,000 limit; at the limit the
  button goes and the footer says `limit reached`. Editing the query, speed, window or types goes back to 500.
- Entities are scanned in ID order, which the footer states: it is not a random sample.
- The previous table stays, dimmed, while a new one loads, and the existing stale and error handling applies. A
  failed "Scan more" keeps the table and offers Retry.
- A reload (Ctrl/Cmd-Enter) sends `refresh: true`, so the table doesn't answer from scans older than the preview's
  page max age (60 s by default).
- A page keeps at most 50,000 units and one answer covers at most 200,000, so a `match split` over long sequences
  can't use unbounded memory. The scan stops before the page that would pass the limit, `scanned` says how far it
  got, and the footer says `stopped at the limit of 200,000 pieces` instead of offering more.
- Nothing is scanned for the table until its tab is open.
- On this tab the table's status line replaces the preview footer's status, "Keep scanning" and "Include unmatched";
  Speed stays. The preview doesn't load further pages by itself while the tab is open.
- The model panel keeps showing the preview's extent, so on this tab its heading adds `first N scanned`.

## API

`POST /cassettes/entities/{type}/sol-groups` (optional `requestId`, cancellable like `sol-examples`):

```
{ query, from, to, messageTypes, params, speed,        // as sol-examples
  maxSequences: 500,                                    // rounded up to whole pages of 100, at most 5000
  groupBy: "plan",                                      // a field, "#matched", or absent for the default
  measure: "amount",                                    // a field, or absent
  refresh: false }                                      // true: rescan pages scanned longer ago than the page max age

{ unit: "sequence", hasMatch: true, scanned: 500, entityTotal: 12340, empty: 3, hasMore: true,
  matchedFilterSkipped: true, restored: 290,            // units that filter MATCHED would have removed
  unitLimitReached: false,                              // the scan stopped at the unit limit
  fields: [{name: "plan", kind: "text"}, {name: "amount", kind: "number"}],
  groupBy: "plan", measure: "amount",
  all: {…row}, groups: [{value: "pro", units: 310, matched: 170, medianOriginalMs, medianReplayedMs,
                         measureCount, sum, average}, …],
  other: null, otherValues: 0 }
```

- `#matched` can't collide with a field, since `#` names are hidden. `groupBy` in the answer is the one used, or
  null for the All row only.
- `kind` is `number`, `duration`, `boolean` or `text`; a field with mixed kinds is `text` and can't be measured.
- `fields` come in the order of the query's `set` steps, then the others by name (`split_index`, `combine` fields…).
- `maxSequences` counts scanned entities. The request is not a cursor: it names the whole extent, and pages
  scanned before come from `SequencePageCache`.
- Errors are those of `sol-examples` (`ERR_SOL_PARSE`, `ERR_SOL_PARAM`, `503` on timeout or cancel).

## Server parts

- `SolScanPartial` gains `units`: per unit its fields, matched flag, recorded and replayed ms (absent for a unit without events). Page mode and the table
  use the same `PartialKey`, so they share partials. `SequencePageCache.weightOf` counts the units.
- New `SolGroups`: a pure function from partials, `groupBy` and `measure` to the answer above.
- `SolMatchService.groups(…)` walks pages through the existing `PageScan` and calls it. No example rows are loaded.

## UI parts

- `ResultTabs`: a `table` tab. Marks, Split, Row layout and Replayed/Recorded are hidden on it, and the group and
  measure pickers take their place.
- `useSolGroups`: a TanStack query, enabled only on this tab, keyed on the debounced query, speed, window, types,
  extent, group and measure; aborting cancels on the server.
- `GroupTable`: a plain semantic table (at most 202 rows), `aria-sort` on the headers, numbers right-aligned.
- The step highlight doesn't apply: the model's highlight buttons are disabled on this tab, with the reason.
- URL: `tab=table`, `group`, `measure`. The extent and the sorting are not stored.

## Tests

- Engine: `Piece.matched` for split pieces, the tail, a match after a split, a replace of a matched piece, combine.
- `SolGroups`: nulls, `1` = `1.0`, mixed kinds, Other's median, ties, no match operation, empty units, default group.
- Service: over the same entities, `scanned` always agrees with count mode, and for `match …` + `filter MATCHED` the
  matched units equal its matched count. A second group reads no page. The cache weight counts units.
- `filter MATCHED`: skipped after a plain `match`; kept before a later match, after `match split`, and when it is part
  of a longer condition.
- UI: pickers, sorting with All and Other pinned, scan more, limit, errors, URL round trip. One e2e flow.
- One timing on the existing preview benchmark data, to show Examples' first page isn't measurably slower.

## Left to the builder

Class and file layout inside these parts, exact styling, and number formatting (reuse the model panel's durations).
