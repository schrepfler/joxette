# Sequence model as a chain with drop-off — design

Gap 5 of the Motif gap analysis (`docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`).

## Why

Every row of the Sequence model panel shows about the same percentage, because `ModelRow.count` counts
matched sequences with a non-empty segment and the UI divides it by all sequences. The panel should show
which step of the pattern loses sequences, so a query that matches less than expected explains itself.

## Goals

1. **Reach per step.** For each step, the number of scanned sequences that got at least that far: some start
   position satisfies the pattern's elements up to and including that step, in order.
2. **Works with zero matches.** The panel shows the chain whenever the query has a pattern and at least one
   sequence was scanned. Today it is empty when nothing matched, which is when it is needed most.
3. **Chain layout.** Steps top to bottom with arrows between them, a bar and percentage for reach.
4. **Step highlight.** Clicking a step highlights it in Examples, Barcode and Paths; clicking it again or
   Escape clears it.
5. Names, timings, the ✂ ⏱ Scale… From here on… buttons, their disabled reasons and stale handling stay.

```
  All      100%  ██████████  500
   ↓
  Prefix         in 80% of matches · median 2d6h
   ↓
■ A         71%  ███████     355
   ↓
■ Unnamed        in 62% of matches · median 22m
   ↓
■ B         26%  ██▌         130    (−45 pts)
   ↓
  Suffix         in 90% of matches
   ↓
  Matched   24%  ██▍         120
```

Non-goals: Motif's outcome and dimension icons; filtering Examples to the sequences that stopped at a step
(a natural follow-up); any change to matching or replay.

Anti-goal: a number that disagrees with the match. Reach never rises down the chain, and Matched equals the
footer's matched count.

## Approaches

- **A. Drop-off (picked by the user).** Reach over all sequences, as above. Needs the engine to report how
  far a failed match got.
- **B. Presence among matches.** UI only, but required steps always read 100 %. Kept as the secondary
  "in N% of matches" text on the steps where it varies.

For A, re-running the engine with shortened patterns would also work, at one extra run per step. Recording
the deepest step inside the matcher costs nothing extra: a failed match has already tried every start and
every quantifier count.

## Behaviour

**Engine (`sol`).** `SolResult` gains `reachedElements`: the largest number of leading non-anchor elements
satisfied by the last `match` / `match split`, from the matcher's own recursion.
- Several sequences at that point (after an earlier split): the largest over them.
- None left: 0.
- An occurrence was found: all elements.
- The `if` condition and the start/end anchors are not steps. A start anchor limits the start positions, so
  it lowers reach by itself. A sequence that satisfies every element but fails `if` or the end anchor has
  full reach and is not matched.

**Server.** `ModelRow` gains `reached`: scanned sequences whose reach includes that element. It is the
scanned total for Prefix and the matched total for Suffix. `count` and the timings keep their meaning.
`SolScanPartial` carries the reach counts, so page mode and count mode still give equal results.
`buildModel` returns rows when nothing matched (count 0, no timings).

**UI.**
- A step whose quantifier allows zero events (`*`, `?`) can't lose anyone. It shows no bar or reach
  percentage, only "in N% of matches". Prefix and Suffix do the same.
- The other steps show reach as a bar, a percentage of scanned sequences and the count. The step with the
  largest drop from the previous shown value also shows it in points.
- The first row is "All" (scanned sequences) and the last is "Matched". When Matched is lower than the last
  step, its tooltip says why: those sequences had every step but failed the `if` condition, the end of the
  pattern or a later operation.
- Untagged `*` steps read "Unnamed" instead of "(gap)".
- "In N% of matches" is left out when nothing matched.
- Highlight: the step's name is a toggle button (`aria-pressed`). Other events fade, as Barcode's highlight
  does today. Prefix and Suffix can be highlighted; All and Matched can't. In split results every occurrence
  of the step is highlighted. It survives tab switches and appended pages, and clears on a new result.
  Barcode's existing "Show its events" uses the same state. It isn't stored in the URL.

## My calls (please check)

- Percentages are of the sequences scanned so far, like the footer, so they move as more pages load.
- The largest drop is marked on one step only, and not at all when no step loses anyone.
- The highlight now survives switching tabs. Today it clears.

## Left to the builder

Bar width, arrow glyph, spacing, and whether the server or the UI decides that a step allows zero events.

## Tests

- **Engine**, parameterized: fails at the first, middle and last step; `*` between steps; a repeated event
  that needs a later start position; start and end anchors; a failing `if`; split with and without an
  occurrence; a match after a split; an empty sequence.
- **Server:** merged pages equal one scan, including reach; a page with no match; reach never rises.
- **UI:** the chain with matches and with none, zero-event steps, the largest-drop mark, highlight toggling
  across the three tabs, keyboard use. One e2e test.
- **Docs:** `docs/stream-timeline.md`, OpenAPI, the `sol-examples` entry in `CLAUDE.md`.
