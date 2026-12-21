# SOL Examples Layout Modes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `Full | Fold | Align | Fold + align` layout mode on the SOL editor's Examples and Barcode views, so each row's match is on screen.

**Architecture:** The pure row layout (`sequenceLayout.ts`) learns to fold each row's leading and trailing untagged run and to offset rows so their first tag shares one column; it reports that column. The editor keeps the mode in the URL (`layout`), shows a segmented control next to Replayed/Recorded, keeps which edge folds the user opened, and the canvas scrolls to the align column on a new result or mode change.

**Tech Stack:** React 19, TypeScript, vitest, Playwright, pnpm (never npm).

**Spec:** `docs/superpowers/specs/2026-12-21-sol-examples-layout-modes-design.md`

## Global Constraints

- UI only; no server change. The mode is presentation only: it never changes what the query matches or replays.
- Tags are never folded.
- Modes and URL values: `Full`→`full`, `Fold`→`fold`, `Align`→`align`, `Fold + align`→`both`; default `both`, dropped from the URL; unknown values parse as `both`; URL writes are replace.
- `FOLD_MIN = 3`, `CONTEXT = 2` (exported constants in `sequenceLayout.ts`).
- The control shows for the Examples and Barcode tabs only; Sunburst/Model/Timing unaffected.
- Edge fold chip label: `⋯ <n> events · <duration>` (`n === 1` → `event`; duration = span of the hidden cells, `compactDuration`). "Longer than FOLD_MIN" in the spec is read as: fold when the events it would hide exceed `FOLD_MIN` (so `both` never folds fewer than 4 events behind 2 context chips).
- pnpm only; never `git stash`; stage files by explicit path.

## Review Focus

1. Infinite scroll appends a page whose row has a wider pre-tag run → the align column moves right; the user expects the rows they're looking at not to jump (keep the viewport anchored by the delta).
2. Recorded view with records the query removed inside the prefix → the fold must cover the whole leading run, including uncovered (`cover -1`) and removed cells, and the fold count must equal the hidden cells.
3. Unmatched rows ("Include unmatched", no tag) → laid out exactly as `Full`, not offset, not folded.
4. A refresh with a saved scroll offset → the restored offset wins over the initial align scroll.
5. A row whose first tag lies past the returned events (server event cap) → treated as having no visible tag (as 3), never offset to a column past its end.

---

### Task 1: Layout modes in `sequenceLayout.ts`

**Files:**
- Modify: `ui/src/components/stream/sequenceLayout.ts`
- Test: `ui/src/components/stream/sequenceLayout.test.ts`

**Interfaces:**
- Produces:
  - `export type LayoutMode = 'full' | 'fold' | 'align' | 'both'`; `export const FOLD_MIN = 3, CONTEXT = 2`.
  - `LayoutOptions` gains `mode?: LayoutMode` (default `'full'`, so existing callers are unchanged) and `openEdges?: ReadonlySet<'prefix' | 'suffix'>` (edges the user unfolded; default empty).
  - `SeqElement` fold variant gains `edge?: 'prefix' | 'suffix'`; an edge fold is `{ kind: 'fold', row, segment: -1, edge }`. `elementKey` appends `:e<edge>`.
  - `SequenceLayout` gains `alignX: number | null` (x of the shared first-tag column; `null` when the mode doesn't align or no row has a visible tag).

Rules (decided here, from the spec):
- **Leading run** = cells before the first cell whose covering segment has `kind === 'tag'`; **trailing run** = cells after the last such cell. Computed on the view's cells (`cellsOf`), so it applies to Replayed and Recorded alike and includes uncovered/removed cells. A row with no tag cell has neither (laid out as `full`).
- **Fold** (`fold`, `both`, edge not in `openEdges`): kept = `CONTEXT` for the leading run in `both`, else 0 (trailing: always 0). Hidden = run length − kept. Fold when hidden > `FOLD_MIN`; the fold chip (width `metrics.foldW`) replaces the hidden cells and sits before the kept ones. Label `⋯ <hidden> events · <compactDuration(span of the hidden cells' timestamps)>`; aria `folded prefix, <n> events, entity <id>` (suffix likewise). Header bars cover only drawn chips.
- **Align** (`align`, `both`): `preW(row)` = x of the row's first tag chip minus `headerW` after folding; `alignX = headerW + max preW` over rows with a tag; each such row's chips and bars shift by `alignX − (headerW + preW(row))`. Width includes the shift.

- [ ] **Step 1: Failing tests** (`@ParameterizedTest`-style `it.each` where cases share a shape):
  - `fullModeIsUnchanged`: default options produce the same layout as before (snapshot one existing fixture via `toEqual` against `mode: 'full'`).
  - `foldsALongPrefixAndSuffix`: prefix 312, tags A A B, suffix 40, `mode: 'fold'` → chips `[fold 312, A, A, B, fold 40]`; fold label `⋯ 312 events · …`; `el` `{ kind: 'fold', row: 0, segment: -1, edge: 'prefix' }`.
  - `foldThreshold` (`it.each`): `fold` mode, prefix 3 → no fold; prefix 4 → fold of 4; `both` mode, prefix 5 → 5 chips (hidden 3, not > 3); prefix 6 → fold 4 + 2 context chips.
  - `openEdgesUnfold`: `openEdges: new Set(['prefix'])` → prefix drawn in full, suffix still folded.
  - `alignsFirstTags`: rows with prefixes 0, 1, 4 in `align` → each row's first tag chip has the same x and `alignX` equals it; `both` likewise with folds.
  - `unmatchedRowsAreFull` (Review Focus 3): a row without tag segments in `both` → identical chips to `full`, no shift; `alignX` computed from the other rows only; all-unmatched → `alignX === null`.
  - `recordedPrefixWithRemovedRecords` (Review Focus 2): recorded view whose leading run includes removed and uncovered cells → one fold whose count equals the hidden cells.
  - `tagPastTheEventCap` (Review Focus 5): segments say the tag starts at `from = events.length` → the row is treated as untagged.
  - `barcodeMetrics`: `metrics: BARCODE_METRICS`, `both` → fold chip width `13`.
- [ ] **Step 2:** `cd ui && pnpm vitest run src/components/stream/sequenceLayout.test.ts` → FAIL.
- [ ] **Step 3:** Implement in `layoutSequences`; `hitTest`, `rectOf`, `elementOrder`, `moveFocus` must handle edge folds (fold chips stay chip-like for focus).
- [ ] **Step 4:** Re-run → PASS; `pnpm tsc --noEmit -p .`; `pnpm vitest run src/components/stream src/components/sol-editor` (no regressions).
- [ ] **Step 5:** Commit `feat(ui): fold and align layout modes for SOL example rows`.

### Task 2: Mode control, URL, edge-fold menu, align scroll

**Files:**
- Modify: `ui/src/components/sol-editor/editorUrlState.ts`, `ResultTabs.tsx`, `StreamEditor.tsx`, `elementMenus.ts`, `ui/src/components/stream/SequenceCanvas.tsx`, `docs/stream-timeline.md`
- Test: `editorUrlState.test.ts`, `ResultTabs.test.tsx`, `elementMenus.test.ts`, `StreamEditor.test.tsx`, `ui/src/components/stream/SequenceCanvas.test.tsx`, `ui/e2e/sol-stream-editor.e2e.ts`

**Interfaces:**
- Consumes: Task 1 (`LayoutMode`, `mode`/`openEdges` options, edge fold elements, `alignX`).
- Produces:
  - `EditorUrlState.layout: LayoutMode` (URL key `layout`).
  - `ResultTabs` props `layout: LayoutMode; onLayout(m: LayoutMode): void; showLayout?: boolean`; a `role="group"` `aria-label="Row layout"` with buttons `Full`, `Fold`, `Align`, `Fold + align` (`aria-pressed`), before the Replayed/Recorded group.
  - `MenuAction` gains `{ type: 'foldEdge'; edge: 'prefix' | 'suffix'; folded: boolean }`; menu items `Unfold prefix` / `Fold prefix` (suffix likewise) on an edge fold chip, and on a prefix/suffix bar or chip while the mode folds.
  - `SequenceCanvas` props `mode?: LayoutMode; openEdges?: ReadonlySet<'prefix' | 'suffix'>`; scrolls `scrollLeft` to `max(0, alignX − headerW − 3 × (chipW + chipGap))` when the result's first page or the mode changes, not on an appended page.

- [ ] **Step 1: Failing tests:**
  - URL: `layout` round trip for each value; `both` omitted; `layout=zzz` → `both`.
  - ResultTabs: the four buttons with `aria-pressed`; clicking `Align` calls `onLayout('align')`; `showLayout={false}` hides the group.
  - Menus: an edge fold chip offers `Unfold prefix`; a prefix chip in `fold` mode offers `Fold prefix`; in `full` mode no edge items.
  - Editor: Examples and Barcode tabs show the control, Sunburst doesn't; choosing `Full` writes `layout=full`; `Unfold prefix` keeps the mode and opens prefixes for all rows; `openEdges` resets on a new query object.
  - Canvas: initial `scrollLeft` per the formula after a new result in `both`; an appended page whose `alignX` grows by `d` adds `d` to `scrollLeft` (Review Focus 1); a `restoreScroll` before the first layout keeps the restored offset (Review Focus 4).
  - E2E (mocked routes): an example with a 300-event prefix shows its first tag chip inside the viewport on load; switching to `Full` scrolls it out.
- [ ] **Step 2:** Run the touched vitest files and the e2e → FAIL.
- [ ] **Step 3:** Implement; edge-open state lives in `StreamEditor` next to `folded`, cleared when the query object changes (same rule as `example`).
- [ ] **Step 4:** `pnpm tsc --noEmit -p .`; `pnpm vitest run src/components/sol-editor src/components/stream`; `pnpm playwright test e2e/sol-stream-editor.e2e.ts`; full `pnpm vitest run` → PASS.
- [ ] **Step 5:** Docs: `docs/stream-timeline.md` editor section (the four modes, default, `layout` URL key, edge folds). Commit `feat(ui): pick how SOL example rows are laid out`.
