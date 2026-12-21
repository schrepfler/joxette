# SOL editor Paths tab (Tree | Radial) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rename the Sunburst tab to Paths and add a sideways tree chart (default) beside the radial one, both drawn from the existing sunburst tree, with labels, distinct prefix/suffix greys and a centred chart.

**Architecture:** The pure layout (`sunburstLayout.ts`) already yields nodes with `depth`, `path` and an angular span; a new pure `pathsTree.ts` projects the same arcs onto columns (depth) and heights (span), so keyboard moves, menus, selection and focus stay shared. `SunburstCanvas` gains a `chart` prop and draws either projection. The editor renames the tab id to `paths`, keeps `tab=sunburst` as an alias, and stores the chart in the URL (`chart`).

**Tech Stack:** React 19, TypeScript, canvas 2D, TanStack Router/Query, vitest + jsdom, Playwright, pnpm.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-paths-tree-design.md`

## Global Constraints

- UI only; no server or API change. Data: `SolBatchResult.sunburst.{replayed,recorded}` as today.
- Tab label `Paths`, tab id and URL value `paths`; `tab=sunburst` parses as `paths`. URL key `chart` = `radial`; default `tree` is left out; unknown → `tree`.
- Chart switch: `role="group"` `aria-label="Chart"` with buttons `Tree`, `Radial` (`aria-pressed`), in the Paths toolbar before "Colour by".
- Tree: column 0 is the zoom focus (`START` when the focus is the root, else the focus node's name), then up to `MAX_COLUMNS = 12` columns; column width `max(72, floor((w − AXIS_W) / (columns + 1)))`, `AXIS_W = 40`, step axis height `AXIS_H = 18`; scrolls horizontally when wider than the panel; 1 px gap between bars; a bar under 1 px is not drawn.
- Tree labels: node name when the bar is ≥ 14 px tall and fits the column (inner padding 4 px each side), else truncated with `…` keeping ≥ 3 characters, else none. Radial labels: horizontal at the arc centroid when ring width ≥ 14 px and the text fits the arc's chord at mid-radius.
- Greys (Tag colour mode only): prefix event `SOL_NEUTRAL.strong` (`#9a938b`), suffix event `SOL_SUFFIX_GREY = '#c9c3bc'`, gap `SOL_NEUTRAL.wash`. An `event` node is suffix when any ancestor on its full root path is a `tag`.
- Both charts horizontally centred in the panel.
- Menu copy: "Show in sunburst" → "Show in Paths". Everything else in the sunburst menus is unchanged.
- Existing test ids stay (`sunburst-root`, `sunburst-canvas`, `sunburst-breadcrumb`); the tree canvas is `paths-tree-canvas`.

## Review Focus

1. Zoomed into a node below a tag → its `event` descendants must still be suffix grey (the tag is above the focus, not in `arc.path`).
2. "Show in Paths" on a node at depth 9–12: Tree draws it without zooming (12 columns); Radial zooms as today (8 rings). `revealNode` must use the active chart's depth limit.
3. A narrow panel with many columns → horizontal scroll; hover, click and context menu must hit the bar under the pointer, scroll offset included.
4. Switching Tree ↔ Radial keeps selection and zoom focus; a selected node the new chart can't draw at that focus is revealed (focus moved), not silently lost.
5. An old link `?tab=sunburst&…` opens Paths, and the next URL write says `tab=paths`.

---

### Task 1: Tree layout, labels and greys (pure)

**Files:**
- Create: `ui/src/components/stream/pathsTree.ts`, `ui/src/components/stream/pathsTree.test.ts`
- Modify: `ui/src/components/stream/sunburstLayout.ts`, `ui/src/components/sol-colors.ts`
- Test: `ui/src/components/stream/sunburstLayout.test.ts`

**Interfaces:**
- Produces:
  - `sunburstLayout.ts`: `layoutSunburst(root, focusId, radius, maxDepth = MAX_RINGS, minSpan = MIN_ARC_RAD)`; `revealNode(root, nodeId, focus, maxDepth = MAX_RINGS)`; `moveArc(layout: Pick<SunburstLayout, 'centre' | 'arcs'>, …)` (unchanged behaviour); `arcFill(arc, mode, tagColors, palette, target, focusAfterTag = false)`; `afterTag(root: SolSunburstNode, focusId: number): boolean` (true when the focus node or an ancestor of it is a tag).
  - `sol-colors.ts`: `export const SOL_SUFFIX_GREY = '#c9c3bc'`.
  - `pathsTree.ts`: `MAX_COLUMNS = 12`, `AXIS_W = 40`, `AXIS_H = 18`, `MIN_COL_W = 72`, `LABEL_MIN_H = 14`;
    `interface TreeLayout { centre: SolSunburstNode; arcs: SunArc[]; columns: number; colW: number; width: number; height: number }`;
    `layoutTree(root, focusId, w, h): TreeLayout` (arcs from `layoutSunburst(root, focusId, 1, MAX_COLUMNS, max(MIN_ARC_RAD, TAU / max(1, h − AXIS_H)))`);
    `cellRect(layout, arc): { x: number; y: number; w: number; h: number }` (x = `AXIS_W + depth × colW`, y = `AXIS_H + a0/TAU × (h − AXIS_H)`, height minus the 1 px gap);
    `hitCell(layout, x, y): SunArc | 'centre' | null` (content coordinates; column 0 below the axis = `'centre'`);
    `fitLabel(text, maxW, measure: (s: string) => number): string | null`.

- [ ] **Step 1: Failing tests.**
  - `layoutTree`: a root with children of counts 3 and 1 in a 400×218 box → two column-1 arcs with `cellRect` heights 150−1 and 50−1, `y` 18 and 168; `columns` = deepest drawn depth; `colW` = `max(72, floor((400 − 40) / (columns + 1)))`; `width` = `40 + (columns + 1) × colW`.
  - A depth-10 node is drawn by `layoutTree` and not by `layoutSunburst` at the same focus.
  - A child spanning less than 1 px of height is not drawn.
  - `hitCell`: a point inside a bar returns its arc; column 0 returns `'centre'`; above the axis or past `width` returns null.
  - `revealNode(root, depth10Id, 0, MAX_COLUMNS)` keeps focus 0; with the default it moves focus (existing behaviour).
  - `fitLabel` via `it.each`: fits → unchanged; too long → `abcdefg…` style truncation; under 3 chars + `…` → null.
  - `arcFill` in Tag mode: prefix event → `#9a938b`; event under a tag → `#c9c3bc`; with `focusAfterTag = true` an event with no tag in `arc.path` → `#c9c3bc`; Event and Reach modes unchanged.
  - `afterTag(root, id)` true for a focus at or below a tag, false at the root.
- [ ] **Step 2:** `pnpm vitest run src/components/stream/pathsTree.test.ts src/components/stream/sunburstLayout.test.ts` → FAIL.
- [ ] **Step 3:** Implement as the Interfaces say. `revealNode` threads `maxDepth` into its internal `isDrawn` and ancestor search.
- [ ] **Step 4:** Same command → PASS; `pnpm tsc --noEmit -p .` clean.
- [ ] **Step 5:** Commit `feat(ui): sideways tree layout for SOL paths`.

### Task 2: Canvas — Tree chart, chart switch, radial labels, centring

**Files:**
- Modify: `ui/src/components/stream/SunburstCanvas.tsx`, `ui/src/components/stream/stream.css`
- Test: `ui/src/components/stream/SunburstCanvas.test.tsx`

**Interfaces:**
- Consumes: Task 1.
- Produces: `SunburstCanvasProps` gains `chart: 'tree' | 'radial'; onChart(c: 'tree' | 'radial'): void`. Tree mode: a scroll container (`data-testid="paths-tree-scroll"`, `overflow-x: auto`) holding canvas `paths-tree-canvas` of `TreeLayout.width × height`; axis text `START`/focus name and `1 … columns` on top, count ticks `0` and focus count on the left. Same hover path highlight, selection/focus rings, breadcrumb, click/double-click/context menu, hidden tree list and keyboard as radial; clicking column 0 zooms out.

- [ ] **Step 1: Failing tests** (jsdom; mock `getBoundingClientRect` as the existing tests do):
  - the Chart group shows `Tree`/`Radial` with `aria-pressed`; clicking Radial calls `onChart('radial')`;
  - `chart="tree"` renders `paths-tree-canvas` and no `sunburst-canvas`; `chart="radial"` the reverse;
  - tree: a click at a bar's `cellRect` centre selects that node; a click in column 0 while zoomed calls `onFocus` with the parent; a context-menu at a bar calls `onMenu` with its id;
  - tree with the scroll container scrolled by 100 px: a click at the bar's screen position minus 100 still hits that bar (Review Focus 3);
  - keyboard on the hidden list moves the same way in both charts (ArrowRight goes to the first child);
  - switching `chart` with a selected depth-10 node: radial calls `onFocus` with the focus `revealNode(root, id, focus)` gives (Review Focus 4);
  - zoomed (`focus`) below a tag: an event node's fill is the suffix grey (spy on the canvas context `fillStyle` assignments, or expose `data-suffix-count` on the canvas — pick one and use it for both charts) (Review Focus 1).
- [ ] **Step 2:** `pnpm vitest run src/components/stream/SunburstCanvas.test.tsx` → FAIL.
- [ ] **Step 3:** Implement. Labels via `fitLabel` with `ctx.measureText`; radial label test: ring width ≥ 14 and text width ≤ `(a1 − a0) × (r0 + r1)/2 × 0.9`. Centring: find why the stage renders left in the editor (the `.sb-stage` already centres; check the canvas's containing widths) and fix it in CSS.
- [ ] **Step 4:** Same command → PASS; `pnpm vitest run src/components/stream` → PASS.
- [ ] **Step 5:** Commit `feat(ui): tree chart for SOL paths`.

### Task 3: Editor — Paths tab, URL, menus, docs, e2e

**Files:**
- Modify: `ui/src/components/sol-editor/ResultTabs.tsx`, `editorUrlState.ts`, `StreamEditor.tsx`, `elementMenus.ts`, `sunburstMenus.ts` (if it names the tab), `docs/stream-timeline.md`, `ui/e2e/sol-stream-editor.e2e.ts`
- Test: `editorUrlState.test.ts`, `ResultTabs.test.tsx`, `elementMenus.test.ts`, `StreamEditor.test.tsx`

**Interfaces:**
- Consumes: Tasks 1–2.
- Produces: `ResultTab = 'examples' | 'paths' | 'barcode'`; `EditorUrlState.chart: 'tree' | 'radial'`; `show-in` action `tab: 'barcode' | 'paths'`.

- [ ] **Step 1: Failing tests:**
  - URL: `?tab=sunburst` parses as `paths`; a write emits `tab=paths`; `chart=radial` round-trips; `tree` omitted; `chart=zzz` → `tree` (Review Focus 5).
  - ResultTabs: tab labels `Examples`, `Paths`, `Barcode`.
  - Menus: the tag bar item reads `Show in Paths` with `action.tab === 'paths'`.
  - Editor: Paths tab shows the Chart group with Tree pressed; clicking Radial writes `chart=radial` and renders `sunburst-canvas`; "Show in Paths" on a depth-10 element in Tree selects it without changing the zoom focus (Review Focus 2); existing sunburst tests updated to the new tab name.
  - E2E: the existing sunburst test clicks `Paths`, keeps its assertions under Radial (`?chart=radial`), and a new test checks the tree: `paths-tree-canvas` visible, its centre x within 2 px of the tab panel's centre x when narrower than the panel, Keep only this path from the hidden tree list works as in the radial test.
- [ ] **Step 2:** `pnpm vitest run src/components/sol-editor` and `pnpm playwright test e2e/sol-stream-editor.e2e.ts` → FAIL.
- [ ] **Step 3:** Implement; `revealNode` gets `chart === 'tree' ? MAX_COLUMNS : MAX_RINGS`.
- [ ] **Step 4:** `pnpm tsc --noEmit -p .`; `pnpm vitest run`; `pnpm playwright test e2e/sol-stream-editor.e2e.ts` → PASS.
- [ ] **Step 5:** Docs: `docs/stream-timeline.md` result-area paragraph (Paths tab, Tree default, Radial, `tab=paths` with the `sunburst` alias, `chart` key, greys, labels). Commit `feat(ui): Paths tab with tree and radial charts`.
