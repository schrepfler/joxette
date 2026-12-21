# SOL examples: layout modes (match in view) — design

Short design (small change). Gap 2 of the Motif gap analysis in
`docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`.

## Intent

In the stream editor's Examples view, rows start at each entity's first event. With hundreds
of prefix events (fixture data: 300+ `marketSet`) the part the query matched is thousands of
pixels to the right, so you can't see the match without hunting for it, and rows can't be compared.
The user wants the match on screen, and wants to pick how the rows are laid out.

## Goals

- A **Layout** mode on the Examples and Barcode views: `Full` | `Fold` | `Align` | `Fold + align`.
- Default `Fold + align`; `Full` is today's layout.
- The choice survives refresh and shared links.

## Non-goals

- No server change; the layout is computed from the examples the preview already returns.
- Sunburst, Model and Timing are not affected.
- No per-row fold memory beyond what gaps already have.

## Anti-goals

- The mode must never change what the query matches or replays. It is presentation only.
- Folding must not hide tags; tags are never folded.

## Approaches considered

- **A. Fold long prefix/suffix:** narrow, simple, reuses the existing gap fold; tags start at different x.
- **B. Align on the first tag:** rows comparable at a glance; canvas very wide, suffixes still run off.
- **C. Fold + align:** narrow and aligned.

Chosen: all four (`Full`, A, B, C) as a mode the user picks, default C. The user asked for them as
a mode of the component after seeing mockups of A, B and C.

## Design

- **Control:** a "Layout" segmented control next to the Replayed/Recorded switch, labels
  `Full`, `Fold`, `Align`, `Fold + align`. Shown for the Examples and Barcode tabs.
- **URL:** a new key `layout` in `editorUrlState` (`full` | `fold` | `align` | `both`), default `both`
  dropped from the URL like the other defaults; unknown values parse as the default. Writes are replace.
- **Fold (modes `fold`, `both`):** a prefix or suffix segment longer than `FOLD_MIN = 3` events is drawn
  as one fold chip (the existing fold chip: `⋯ <n> events · <duration>`). In `both`, the last
  `CONTEXT = 2` prefix events before the first tag stay visible and the fold counts the rest.
  Clicking a prefix/suffix fold chip opens that kind (prefix or suffix) for all rows, as a gap fold does
  today; opened state is per view session, not in the URL.
- **Align (modes `align`, `both`):** each row is offset so its first tag starts in one shared column
  (the maximum over rows of the width before the first tag). Rows with no tag (unmatched rows from
  "Include unmatched") are not offset. On a new result or mode change the canvas scrolls so the shared
  column is in view (left of it: one fold chip plus the context in `both`, or a few chips in `align`).
- **Barcode:** same modes on the compact metrics (fold chip uses the compact `foldW`).
- **Recorded view:** the same rules on the recorded cells (prefix/suffix = cells before the first /
  after the last tagged cell).
- **Where:** `ui/src/components/stream/sequenceLayout.ts` (`layoutSequences` gains a `mode` option and
  returns the align column), `SequenceCanvas.tsx` (initial scroll to the align column, which yields to a
  restored scroll offset after a refresh), the editor toolbar and `editorUrlState.ts`.

## Calls left to the builder

- Exact segmented-control styling (reuse the Replayed/Recorded switch's styles in `buttonStyles.ts`).
- Keyboard navigation across fold chips follows the existing `moveFocus` rules.
- `FOLD_MIN` and `CONTEXT` are constants, tuned after trying on real data.
