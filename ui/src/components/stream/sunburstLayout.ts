import { interpolateRgb } from 'd3-interpolate'
import type { SolSunburstNode } from '../../api/client'
import { SOL_NEUTRAL, type SolTagColor } from '../sol-colors'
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

function subtreeDepth(node: SolSunburstNode): number {
  let d = 0
  for (const c of node.children) d = Math.max(d, 1 + subtreeDepth(c))
  return d
}

export function layoutSunburst(root: SolSunburstNode, focusId: number, radius: number): SunburstLayout {
  const focusPath = findPath(root, focusId) ?? []
  const centre = focusPath.length ? focusPath[focusPath.length - 1] : root
  const rings = Math.max(1, Math.min(MAX_RINGS, subtreeDepth(centre)))
  const inner = CENTRE_FRACTION * radius
  const width = (radius - inner) / rings
  const arcs: SunArc[] = []

  const walk = (parent: SolSunburstNode, a0: number, a1: number, depth: number, path: SolSunburstNode[]) => {
    if (depth > MAX_RINGS || parent.count <= 0) return
    let start = a0
    for (const child of parent.children) {
      const span = (a1 - a0) * child.count / parent.count
      const end = start + span
      if (span >= MIN_ARC_RAD) {
        const p = [...path, child]
        arcs.push({ node: child, path: p, depth, a0: start, a1: end, r0: inner + (depth - 1) * width, r1: inner + depth * width })
        walk(child, start, end, depth + 1, p)
      }
      start = end
    }
  }
  walk(centre, 0, TAU, 1, [])
  return { centre, arcs, radius }
}

export function hitArc(layout: SunburstLayout, x: number, y: number): SunArc | 'centre' | null {
  const r = Math.hypot(x, y)
  if (r > layout.radius) return null
  if (r <= CENTRE_FRACTION * layout.radius) return 'centre'
  let angle = Math.atan2(x, -y)
  if (angle < 0) angle += TAU
  return layout.arcs.find(a => r >= a.r0 && r < a.r1 && angle >= a.a0 && angle < a.a1) ?? null
}

export type SunColourMode = 'tag' | 'event' | 'reach'

export function arcFill(
  arc: SunArc, mode: SunColourMode, tagColors: Record<string, SolTagColor>,
  palette: string[], target: string | null,
): string {
  const node = arc.node
  if (mode === 'event') return palette[colourIndex(node.name, palette.length)]
  if (mode === 'reach' && target) {
    const end = tagColors[target]?.strong ?? SOL_NEUTRAL.strong
    const share = node.count > 0 ? (node.reaches[target] ?? 0) / node.count : 0
    return interpolateRgb(SOL_NEUTRAL.wash, end)(share)
  }
  if (node.kind === 'tag') return tagColors[node.name]?.strong ?? SOL_NEUTRAL.strong
  if (node.kind === 'gap') return SOL_NEUTRAL.wash
  return SOL_NEUTRAL.strong
}

export function moveArc(
  layout: SunburstLayout, currentId: number,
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

export function nodeLabel(node: SolSunburstNode, total: number): string {
  const pct = total > 0 ? Math.round(node.count / total * 100) : 0
  return `${node.name} · ${node.count} ${node.count === 1 ? 'sequence' : 'sequences'} · ${pct}%`
}
