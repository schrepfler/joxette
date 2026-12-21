# SOL editor: row markers, column headers and split pieces — design

Motif gap 4 (`docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`, "Row styling").

## Intent

The rows in the Examples tab should show where each tag is at a glance. Today every segment gets a full-height,
strongly coloured, labelled bar: prefix, suffix and every unnamed `*` gap look as heavy as a real tag. So the tags
don't stand out. Motif marks a tag with a thin coloured line and a small label, and leaves the rest nearly unmarked.
It also has column headers and, after `match split`, `split_index` / `split_count` columns. Our engine computes
both of those fields and then drops them.

## Goals

1. **Markers.** A `Bars | Markers` view option, default Markers:
   - a tag gets a 2 px line in its colour across its chips, with its label in small bold text in the tag colour
     above the line's start;
   - prefix, suffix and unnamed gaps get a faint 1 px hairline (grid colour) and no label;
   - a multi-event tag is one unbroken line across its chips, including the spaces between them;
   - **label tabs (user's rule):** only the first of a run gets a label tab. When the next tagged segment carries
     the same tag (successive matches of one tag, e.g. across split pieces), its line simply joins the previous one,
     with no break and no new tab. When a different tag starts, it gets its own tab;
   - otherwise different segments stay 2 px apart, so the break shows where one ends.

   Bars is today's drawing, unchanged. The option applies to Examples and Barcode. In Barcode there are no labels,
   only a thin line for tags and a hairline for the rest.
2. **The hit areas don't move.** Markers and hairlines keep today's bar rectangles as their click, hover,
   context-menu and keyboard targets. Every prefix, suffix and gap menu keeps working.
3. **Column headers.** A header row above the rows: `Entity`, then one header per field column, then `Sequence`.
   It stays fixed while the rows scroll vertically. The Sequence header stays put while the rows scroll sideways.
4. **Split pieces.** The engine reports the pieces of each sequence, and **every match is tagged**: in `match split`
   the engine returns each occurrence's tag positions (today only the first occurrence's), remapped onto the merged
   sequence, so they stay right after a later `filter` drops a piece (this also fixes that existing shift).
   A piece is one `split_index` group as the engine numbers it: the events before a match together with that
   match; the tail after the last match is its own piece. With more than one piece, a split view option
   `Off | Dividers | Rows` (default Dividers) chooses how they show:
   - **Off:** one row per entity, as today.
   - **Dividers:** one row per entity. A dashed vertical divider sits where each piece after the first starts,
     with the piece's `split_index` above it. A `split_count` field column is shown.
   - **Rows:** one row per piece. Each row repeats the entity id and shows that piece's events, with
     `split_index` and `split_count` columns. The tab's count line says "N pieces of M entities". Totals, the
     model, Paths and replay still count entities.

   The control shows only when some shown example has more than one piece. In the Recorded view it is disabled
   (tooltip says why) and acts as Off: recorded rows don't map cleanly onto pieces.
   Barcode gets Dividers (no labels), Rows, the header row and field columns.
   Rows mode, keyboard and links: Up/Down step through piece rows; `example=` scrolls to the entity's first
   piece; every piece row keeps the entity's full row menu. A divider's tooltip lists its piece's fields.
   The 80-event cap: counts use the engine's values; pieces the cap cuts are marked "+k more pieces" on the
   last shown piece.
5. **Field columns.** Each example carries its sequence's fields: the final sequence's dims, which is what
   `combine` produces, plus `split_count` when split. In Rows mode a row shows its own piece's dims. `entity_id`
   never gets a column (the Entity column shows it). Each field name present in any shown example gets a column
   (at most 4, then a `+N` header whose tooltip lists the rest). Values are short text: numbers as they are, other
   values truncated with `…`.
6. **URL.** `marks=bars` (Markers is the default and is omitted) and `split=off|rows` (Dividers is omitted),
   like `layout` and `chart`.

## Non-goals

- Taller rows or larger chips (Motif's sizes). The chips stay the same size.
- Changing what replays. Split pieces are a display of the same merged sequence that replay sends.
- Per-piece segments, timing or tags. Rows mode slices the existing row at piece boundaries.
- Sorting or filtering by a field column.

## Anti-goals

- A prefix, suffix or gap menu becomes unreachable.
- Rows mode makes counts, model or Paths silently disagree with each other. Only the row list changes, and the
  count line says so.

## Approaches considered

For the markers:
- **A. Motif-style markers.** Thin tag lines, hairlines for the rest. **Picked**, offered as a view option next
  to today's Bars.
- **B. Lighter bars.** Keep the bar band and wash out prefix, suffix and gaps. It changes less, but the tags stand
  out less.

For split (all three are offered as the `split` view option; Dividers is the default):
1. **Off.** No split marking, and no server change.
2. **Dividers in the row.** Keeps "one row = one entity that replays", so nothing else changes meaning.
3. **One row per piece**, like Motif. Closest to Motif, but rows no longer equal entities.

## Server

- `SolResult` gains `pieces: List<Piece>` with `Piece(int from, int to, Map<String,Object> dims)`. These are
  contiguous ranges over `sequence().events()`, in order, built from `state.sequences()` just before `mergeTo`,
  with sub-sequences of the same `split_index` joined into one piece.
- In split mode the element spans (and tag spans) of every occurrence are kept and carried through later
  operations, so segments cover every match in merged-sequence indices.
  There is one piece covering everything when no split survives, for example without `match split` or after
  `combine`.
- `SolSequenceExample` gains `fields: Map<String,Object>` (the final sequence's dims, plus `split_count` when there
  is more than one piece) and `pieces: List<{from, to, dims}>`, clipped to the event cap like `segments`. A piece
  starting past the cap is dropped. This applies to page mode and count mode alike.
- The JSON stays backward compatible: the new fields are additive.

## UI

- `sequenceLayout`:
  - gains a `marks: 'bars' | 'markers'` option and a `split: 'off' | 'dividers' | 'rows'` option;
  - in rows mode, `LaidRow` gains `piece` (index) and `fields`;
  - the header column grows by the field columns.

  Laid bars keep their rectangles. Only `SequenceCanvas` paints them differently.
- In rows mode a row's `example` stays the example index, so menus and selection still refer to the example. The
  `pieces` range picks the events shown. An element key gains the piece where needed.
- The layout modes (`Full | Fold | Align | Fold + align`) apply per laid row, so in rows mode each piece folds
  and aligns on its own.
- `SequenceCanvas` paints the header row, the field cells, the dividers and the markers. The hidden accessible list
  reads "piece 2 of 3" and the field values in each row's label.
- `editorUrlState` adds `marks` and `split`.

## Calls made after the builder check (proposed, not the user's)

Piece = `split_index` group; recorded view disables split; Barcode gets Dividers without labels, Rows, headers and
columns; per-piece dims in Rows, divider tooltip in Dividers; Up/Down by piece, `example=` to the first piece, full
row menu on every piece; true counts and a "+k more pieces" mark under the cap; no `entity_id` column.

## Left to the builder

- Exact pixel offsets of the label above the line, and the divider dash pattern.
- Column widths, within reason: about 72 px per field column.
- How the `+N` overflow header looks.
