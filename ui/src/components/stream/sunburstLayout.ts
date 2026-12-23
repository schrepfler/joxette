import { interpolateRgb } from 'd3-interpolate'
import type { SolSunburstNode } from '../../api/client'
import { SOL_NEUTRAL, suffixGrey, washOn, type SolTagColor } from '../sol-colors'
import type { StepHighlight } from './sequenceLayout'
import { colourIndex } from './streamDraw'

export interface SunArc {
  node: SolSunburstNode
  /** Nodes below the layout's centre down to and including `node`. */
  path: SolSunburstNode[]
  /** 1 = first ring. */
  depth: number
  a0: number
  a1: number
  r0: number
  r1: number
}
export interface SunburstLayout { centre: SolSunburstNode; arcs: SunArc[]; radius: number }

export const CENTRE_FRACTION = 0.16
export const MAX_RINGS = 8
export const MIN_ARC_RAD = 0.5 * Math.PI / 180

const TAU = 2 * Math.PI

/** Nodes below the root down to and including the target; [] for the root; null when absent. */
export function findPath(root: SolSunburstNode, id: number): SolSunburstNode[] | null {
  if (root.id === id) return []
  for (const child of root.children) {
    const sub = findPath(child, id)
    if (sub) return [child, ...sub]
  }
  return null
}

/**
 * The ids of a model step's nodes: a pattern element's own, the event nodes with no element node above them (prefix), or
 * those with one above and none below (suffix; one below too is a removed record inside the match). Never the root.
 */
export function nodesOfStep(root: SolSunburstNode, h: StepHighlight): Set<number> {
  const ids = new Set<number>()
  /** Returns whether an element node lies below `parent`. */
  const walk = (parent: SolSunburstNode, afterElement: boolean): boolean => {
    let elementBelow = false
    for (const c of parent.children) {
      const isElement = c.kind === 'tag' || c.kind === 'gap'
      const below = walk(c, afterElement || isElement)
      if (typeof h === 'number' ? c.element === h
        : !isElement && (h === 'prefix' ? !afterElement : afterElement && !below)) ids.add(c.id)
      elementBelow ||= isElement || below
    }
    return elementBelow
  }
  walk(root, false)
  return ids
}

/**
 * `maxDepth`: rings drawn below the centre (the tree chart draws more columns than the radial one draws rings);
 * `minSpan`: the narrowest arc drawn, in radians of the full circle.
 */
export function layoutSunburst(root: SolSunburstNode, focusId: number, radius: number,
  maxDepth = MAX_RINGS, minSpan = MIN_ARC_RAD): SunburstLayout {
  const focusPath = findPath(root, focusId) ?? []
  const centre = focusPath.length ? focusPath[focusPath.length - 1] : root
  const arcs: SunArc[] = []

  const walk = (parent: SolSunburstNode, a0: number, a1: number, depth: number, path: SolSunburstNode[]) => {
    if (depth > maxDepth || parent.count <= 0) return
    let start = a0
    for (const child of parent.children) {
      const span = (a1 - a0) * child.count / parent.count
      const end = start + span
      if (span >= minSpan) {
        const p = [...path, child]
        arcs.push({ node: child, path: p, depth, a0: start, a1: end, r0: 0, r1: 0 })
        walk(child, start, end, depth + 1, p)
      }
      start = end
    }
  }
  walk(centre, 0, TAU, 1, [])
  // Rings share the radius by the deepest arc actually drawn: a subtree too thin to draw takes no ring.
  const rings = Math.max(1, ...arcs.map(a => a.depth))
  const inner = CENTRE_FRACTION * radius
  const width = (radius - inner) / rings
  for (const a of arcs) {
    a.r0 = inner + (a.depth - 1) * width
    a.r1 = inner + a.depth * width
  }
  return { centre, arcs, radius }
}

const isDrawn = (root: SolSunburstNode, focusId: number, id: number, maxDepth: number) =>
  layoutSunburst(root, focusId, 1, maxDepth).arcs.some(a => a.node.id === id)

/**
 * The zoom focus that draws `nodeId`, and the node to select there. Keeps `focus` when the node is already
 * drawn; otherwise starts at its ancestor `maxDepth` levels up (the root when that is ≤ 0) and zooms toward
 * its parent until its arc is drawn. A node too thin to draw even around its parent gives way to the parent
 * (and so on up); `node` is null when nothing on the path can be drawn or the id is not in the tree.
 */
export function revealNode(root: SolSunburstNode, nodeId: number, focus: number,
  maxDepth = MAX_RINGS): { focus: number; node: number | null } {
  const path = findPath(root, nodeId)
  if (!path || path.length === 0) return { focus, node: null }
  if (isDrawn(root, focus, nodeId, maxDepth)) return { focus, node: nodeId }
  // path[k - 1] is the ancestor at depth k; depth 0 is the root.
  const ancestorAt = (depth: number) => (depth <= 0 ? root : path[depth - 1])
  for (let depth = Math.max(0, path.length - maxDepth); depth < path.length; depth++) {
    const candidate = ancestorAt(depth).id
    if (isDrawn(root, candidate, nodeId, maxDepth)) return { focus: candidate, node: nodeId }
  }
  if (path.length === 1) return { focus, node: null }
  return revealNode(root, path[path.length - 2].id, focus, maxDepth)
}

export function hitArc(layout: SunburstLayout, x: number, y: number): SunArc | 'centre' | null {
  const r = Math.hypot(x, y)
  if (r > layout.radius) return null
  if (r <= CENTRE_FRACTION * layout.radius) return 'centre'
  let angle = Math.atan2(x, -y)
  if (angle < 0) angle += TAU
  // Rings are half-open [r0, r1), except that the outer edge (r === radius) belongs to the outermost ring.
  const outer = layout.arcs.reduce((m, a) => Math.max(m, a.r1), 0)
  return layout.arcs.find(a => r >= a.r0 && (r < a.r1 || (a.r1 === outer && r <= layout.radius))
    && angle >= a.a0 && angle < a.a1) ?? null
}

export type SunColourMode = 'tag' | 'event' | 'reach'

/** The zoom focus is a tag or lies below one: every event drawn under it is a suffix event. */
export function afterTag(root: SolSunburstNode, focusId: number): boolean {
  return (findPath(root, focusId) ?? []).some(n => n.kind === 'tag')
}

/** `focusAfterTag`: {@link afterTag} of the layout's focus (a tag above the focus is not in `arc.path`). */
export function arcFill(
  arc: SunArc, mode: SunColourMode, tagColors: Record<string, SolTagColor>,
  palette: string[], target: string | null, focusAfterTag = false, dark = false,
): string {
  const node = arc.node
  if (mode === 'event') return palette[colourIndex(node.name, palette.length)]
  if (mode === 'reach' && target) {
    const end = tagColors[target]?.strong ?? SOL_NEUTRAL.strong
    const share = node.count > 0 ? (node.reaches[target] ?? 0) / node.count : 0
    return interpolateRgb(washOn(SOL_NEUTRAL, dark), end)(share)
  }
  if (node.kind === 'tag') return tagColors[node.name]?.strong ?? SOL_NEUTRAL.strong
  if (node.kind === 'gap') return washOn(SOL_NEUTRAL, dark)
  // an event after a tag on its path is a suffix event, one before every tag a prefix event
  const suffix = focusAfterTag || arc.path.slice(0, -1).some(n => n.kind === 'tag')
  return suffix ? suffixGrey(dark) : SOL_NEUTRAL.strong
}

export function moveArc(
  layout: Pick<SunburstLayout, 'centre' | 'arcs'>, currentId: number,
  key: 'ArrowLeft' | 'ArrowRight' | 'ArrowUp' | 'ArrowDown' | 'Home' | 'End',
): number {
  const { arcs } = layout
  if (key === 'Home') return arcs[0]?.node.id ?? currentId
  if (key === 'End') return arcs[arcs.length - 1]?.node.id ?? currentId
  const cur = arcs.find(a => a.node.id === currentId)
  if (!cur) return currentId
  if (key === 'ArrowRight') {
    return arcs.find(a => a.depth === cur.depth + 1 && a.path[cur.depth - 1] === cur.node)?.node.id ?? currentId
  }
  const parent = cur.path.length > 1 ? cur.path[cur.path.length - 2] : null
  if (key === 'ArrowLeft') return parent ? parent.id : layout.centre.id
  const sibs = arcs.filter(a => a.depth === cur.depth && (parent ? a.path[a.path.length - 2] === parent : a.path.length === 1))
  const i = sibs.indexOf(cur)
  const next = key === 'ArrowDown' ? sibs[i + 1] : sibs[i - 1]
  return next?.node.id ?? currentId
}

/** Radial arc labels need at least this ring width. */
const INK_DARK = '#1c1917'
const INK_LIGHT = '#ffffff'

/** Whether a page colour is a dark one, by the ink it takes. */
export const isDarkPage = (paper: string): boolean => inkFor(paper, INK_DARK) === INK_LIGHT

/** Label ink for a fill: dark on light fills, white on dark ones; `fallback` when the fill can't be parsed. */
export function inkFor(fill: string, fallback: string): string {
  let rgb: number[] | null = null
  const hex = /^#([0-9a-f]{6})$/i.exec(fill.trim())
  if (hex) rgb = [0, 2, 4].map(i => parseInt(hex[1].slice(i, i + 2), 16))
  const fn = /^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)/i.exec(fill.trim())
  if (fn) rgb = [fn[1], fn[2], fn[3]].map(Number)
  if (!rgb) return fallback
  const lin = (c: number) => { const v = c / 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4 }
  const l = 0.2126 * lin(rgb[0]) + 0.7152 * lin(rgb[1]) + 0.0722 * lin(rgb[2])
  // the luminance where white and near-black text have equal contrast
  return l > 0.18 ? INK_DARK : INK_LIGHT
}

export const RADIAL_LABEL_MIN = 14

/**
 * The widest horizontal label an arc holds at its centroid: the text crosses the ring by |sin θ| of its width and runs
 * along the arc by |cos θ|, so it must fit both the ring width and the chord at mid-radius (each with a 10 % margin).
 */
export function radialLabelRoom(arc: SunArc): number {
  const ring = arc.r1 - arc.r0
  if (ring < RADIAL_LABEL_MIN) return 0
  const th = (arc.a0 + arc.a1) / 2
  const chord = (arc.a1 - arc.a0) * (arc.r0 + arc.r1) / 2
  const across = Math.abs(Math.sin(th))
  const along = Math.abs(Math.cos(th))
  return Math.min(across > 1e-9 ? ring * 0.9 / across : Infinity, along > 1e-9 ? chord * 0.9 / along : Infinity)
}

export function nodeLabel(node: SolSunburstNode, total: number): string {
  const pct = total > 0 ? Math.round(node.count / total * 100) : 0
  return `${node.name} · ${node.count} ${node.count === 1 ? 'sequence' : 'sequences'} · ${pct}%`
}
