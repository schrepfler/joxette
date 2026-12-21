// The paths tree as a sideways chart (Motif's common-paths view): the zoom focus in column 0, then one column per
// step, each bar as tall as its share of the focus's sequences. A projection of the radial layout: same arcs, same
// depths and paths, so hit testing aside everything (keyboard, menus, reveal) is shared with the sunburst.
import type { SolSunburstNode } from '../../api/client'
import { MIN_ARC_RAD, layoutSunburst, type SunArc } from './sunburstLayout'

export const MAX_COLUMNS = 12
/** Left count axis width and top step axis height, in CSS pixels. */
export const AXIS_W = 40
export const AXIS_H = 18
export const MIN_COL_W = 72
/** Bars shorter than this carry no label. */
export const LABEL_MIN_H = 14

const TAU = 2 * Math.PI

export interface TreeLayout {
  centre: SolSunburstNode
  arcs: SunArc[]
  /** Step columns drawn after the focus column. */
  columns: number
  colW: number
  width: number
  height: number
}

export function layoutTree(root: SolSunburstNode, focusId: number, w: number, h: number): TreeLayout {
  const usable = Math.max(1, h - AXIS_H)
  // a bar under 1 px is not drawn, nor anything the radial chart would drop
  const { centre, arcs } = layoutSunburst(root, focusId, 1, MAX_COLUMNS, Math.max(MIN_ARC_RAD, TAU / usable))
  const columns = Math.max(1, ...arcs.map(a => a.depth))
  const colW = Math.max(MIN_COL_W, Math.floor((w - AXIS_W) / (columns + 1)))
  return { centre, arcs, columns, colW, width: AXIS_W + (columns + 1) * colW, height: h }
}

const usableH = (l: TreeLayout) => Math.max(1, l.height - AXIS_H)

/** A bar in content coordinates, without its 1 px gap to the right and below. */
export function cellRect(l: TreeLayout, arc: SunArc): { x: number; y: number; w: number; h: number } {
  const y0 = AXIS_H + arc.a0 / TAU * usableH(l)
  const y1 = AXIS_H + arc.a1 / TAU * usableH(l)
  return { x: AXIS_W + arc.depth * l.colW, y: y0, w: l.colW - 1, h: y1 - y0 - 1 }
}

/** The bar at a content point, `'centre'` in the focus column, null on the axes or past the chart. */
export function hitCell(l: TreeLayout, x: number, y: number): SunArc | 'centre' | null {
  if (x < AXIS_W || x >= l.width || y < AXIS_H || y > l.height) return null
  const col = Math.floor((x - AXIS_W) / l.colW)
  if (col === 0) return 'centre'
  const f = (y - AXIS_H) / usableH(l) * TAU
  return l.arcs.find(a => a.depth === col && f >= a.a0 && f < a.a1) ?? null
}

/** `text` when it fits `maxW`, else its longest prefix (≥ 3 characters) plus `…` that fits, else null. */
export function fitLabel(text: string, maxW: number, measure: (s: string) => number): string | null {
  if (measure(text) <= maxW) return text
  for (let k = text.length - 1; k >= 3; k--) {
    const s = `${text.slice(0, k)}…`
    if (measure(s) <= maxW) return s
  }
  return null
}
