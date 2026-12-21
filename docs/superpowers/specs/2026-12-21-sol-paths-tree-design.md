# SOL editor: Paths tab with a sideways tree — design

Gap 3 of the Motif gap analysis (`docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`).

## Intent

Motif shows the common paths through the matched sequences as a sideways tree: one column per step,
each bar as tall as the share of sequences taking that path, names inside the bars. Our Sunburst draws
the same tree radially, but without labels it has to be read by hovering, prefix and suffix events share
one grey, and the chart sits left in its panel. The goal is to read the common paths at a glance.

## Goals

- The Sunburst tab becomes **Paths**, with a `Tree | Radial` switch. Tree is the default.
- Tree: columns left to right = steps (the zoom focus first), bar height ∝ `count`, names inside bars
  wide and tall enough to hold them (truncated with `…`), a step axis on top (`START`, 1, 2, …) and a
  count axis on the left (0 … focus count).
- Both charts: prefix and suffix events in distinct greys; the chart centred in its panel; labels on
  radial arcs that have room.
- Everything the Sunburst does today works the same in both charts: colour by tag / event / chance of
  reaching, hover highlight of the path and the breadcrumb (path, count, share, durations), click to
  select, zoom (focus) and zoom out, keyboard moves, the hidden node list, node menus, "Show in
  Sunburst"/"Show these k in Examples" (renamed "Show in Paths"), `revealNode` for nodes past the shown
  depth.

## Non-goals

- No server change: the tree is drawn from the existing `sunburst {replayed, recorded}` trees (depth
  ≤ 12, nodes under `max(1, ceil(root × 0.5/360))` already pruned).
- No A/B compare colouring (Motif's "colour by compare"): we have no second sample.
- Our per-sequence Barcode keeps its name and behaviour.

## Anti-goals

- The two charts must never disagree: same layout data, same selection, same focus, same menus.
- Shared links keep working: `tab=sunburst` still opens the Paths tab.

## Approaches

- **A. One Paths tab with a `Tree | Radial` switch (chosen).** One place, shared toolbar, breadcrumb
  and menus.
- B. A fourth tab "Tree": easier to find, but four tabs and the same menus in two places.
- C. Motif's names (tree = "Barcode", ours renamed): familiar to Motif users, but moves a name
  people here already use.

## Decisions (my calls, approved as a whole)

- **One layout, two projections.** `sunburstLayout` keeps computing nodes with `depth`, `path` and
  their angular span; the tree maps span → vertical span and depth → column. Hit testing, keyboard
  moves (`moveArc`: Up/Down siblings, Right first child, Left parent), menus and the hidden list are
  shared. The tree's focus node is the left column (as the radial centre): clicking it zooms out.
- **URL.** `tab=paths` (written); `tab=sunburst` still parses as `paths`. New key `chart=radial`;
  the default `tree` is left out.
- **Greys.** An `event` node with no `tag` ancestor on its path is prefix, one after a tag is suffix.
  Prefix keeps `SOL_NEUTRAL.strong`; suffix gets a lighter neutral; gaps keep the wash. Applies in both
  charts, in the Tag colour mode only (Event and Reach colour by their own rules).
- **Tree sizing.** Fills the panel height; column width = panel width ÷ shown columns, at least 72 px,
  scrolling horizontally beyond that; 1 px gaps between bars; a bar shorter than 1 px is not drawn (as
  the radial `MIN_ARC_RAD`).
- **Labels.** Tree: the node name when the bar is ≥ 14 px tall and the name fits the column, else
  truncated, else none. Radial: a horizontal label at the arc's centroid when it fits inside the arc.
  The hidden list keeps the full labels either way.
- **Centring.** Both charts centred horizontally in the panel.

## Left to the builder

- The exact suffix grey (must stay distinguishable from prefix and gap in light and dark themes).
- Axis tick spacing and font sizes, matched to the existing canvas fonts.
- Whether the tree and radial renderers live in one canvas component or two sharing a hook.
