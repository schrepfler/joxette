/**
 * Ordinal layout of SOL example sequences (Motif-style): one row per entity, equal-width event chips,
 * header bars over each pattern-element segment. Order matters, proportions do not: a chip's x is its
 * slot index × chip width, never a time. Pure, no DOM.
 */
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_NEUTRAL, type SolTagColor } from '../sol-colors'
import { compactDuration, duration } from './streamDraw'

export const CHIP_W = 64, CHIP_GAP = 2, CHIP_H = 22, BAR_H = 14, ROW_H = 44, HEADER_W = 120

/** Top of the bar band and of the chip band, relative to the row's y. Rows keep a 4 px gutter below. */
export const BAR_TOP = 2
export const CHIP_TOP = BAR_TOP + BAR_H + 2

const STEP = CHIP_W + CHIP_GAP
/** A folded gap is one chip two slots wide. */
const FOLD_W = 2 * CHIP_W + CHIP_GAP

export type SeqElement =
  | { kind: 'row'; row: number }
  | { kind: 'bar'; row: number; segment: number }
  | { kind: 'chip'; row: number; segment: number; index: number }
  | { kind: 'fold'; row: number; segment: number }

export interface LaidChip {
  x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; tip: string
  /** The accessible list item's label. */
  ariaLabel: string
}
export interface LaidBar { x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; ariaLabel: string }
export interface LaidRow { y: number; entityId: string; bars: LaidBar[]; chips: LaidChip[] }
export interface SequenceLayout { rows: LaidRow[]; width: number; height: number }

export function elementKey(e: SeqElement): string {
  switch (e.kind) {
    case 'row': return `row:${e.row}`
    case 'bar': return `bar:${e.row}:${e.segment}`
    case 'chip': return `chip:${e.row}:${e.segment}:${e.index}`
    case 'fold': return `fold:${e.row}:${e.segment}`
  }
}

const segmentName = (s: SolSegment) => (s.kind === 'tag' && s.label ? s.label : s.kind)
const colourOf = (s: SolSegment | undefined, tagColors: Record<string, SolTagColor>) =>
  s && s.kind === 'tag' && s.label ? tagColors[s.label] ?? SOL_NEUTRAL : SOL_NEUTRAL
const timing = (s: SolSegment) => `${compactDuration(s.originalMs)} → ${compactDuration(s.replayedMs)}`

function chipTip(ex: SolSequenceExample, i: number): string {
  const ts = ex.timestamps[i]
  let tip = ts ? `${ex.events[i]} · ${ts}` : ex.events[i]
  const prev = i > 0 ? Date.parse(ex.timestamps[i - 1] ?? '') : NaN
  const cur = Date.parse(ts ?? '')
  if (Number.isFinite(prev) && Number.isFinite(cur)) tip += ` · dt +${duration(cur - prev)}`
  return tip
}

export function layoutSequences(examples: SolSequenceExample[], tagColors: Record<string, SolTagColor>,
  folded: ReadonlySet<number>): SequenceLayout {
  let width = 0
  const rows = examples.map((ex, r): LaidRow => {
    const n = ex.events.length
    // The segment covering each returned event (-1: none, drawn neutral).
    const cover = new Array<number>(n).fill(-1)
    ex.segments.forEach((s, si) => {
      for (let i = Math.max(0, s.from); i < Math.min(n, s.to); i++) cover[i] = si
    })
    const chips: LaidChip[] = []
    const bars: LaidBar[] = []
    let x = HEADER_W
    let i = 0
    while (i < n) {
      const si = cover[i]
      const s = ex.segments[si]
      if (s && s.element !== null && s.kind === 'gap' && folded.has(s.element)) {
        const label = `⋯ ${s.count} events · ${timing(s)}`
        chips.push({
          x, w: FOLD_W, label, colour: SOL_NEUTRAL, el: { kind: 'fold', row: r, segment: si }, tip: label,
          ariaLabel: `folded gap, ${s.count} events, ${timing(s)}, entity ${ex.entityId}`,
        })
        x += FOLD_W + CHIP_GAP
        while (i < n && cover[i] === si) i++
        continue
      }
      const start = x
      do {
        chips.push({
          x, w: CHIP_W, label: ex.events[i], colour: colourOf(s, tagColors),
          el: { kind: 'chip', row: r, segment: si, index: i }, tip: chipTip(ex, i),
          ariaLabel: `${ex.events[i]}, step ${i + 1} of ${n}, entity ${ex.entityId}`,
        })
        x += STEP
        i++
      } while (i < n && cover[i] === si)
      if (s) {
        bars.push({
          x: start, w: x - CHIP_GAP - start, label: segmentName(s), colour: colourOf(s, tagColors),
          el: { kind: 'bar', row: r, segment: si }, ariaLabel: `${segmentName(s)}, ${s.count} events, ${timing(s)}`,
        })
      }
    }
    width = Math.max(width, x)
    return { y: r * ROW_H, entityId: ex.entityId, bars, chips }
  })
  return { rows, width, height: rows.length * ROW_H }
}

export function rectOf(layout: SequenceLayout, e: SeqElement): { x: number; y: number; w: number; h: number } {
  const row = layout.rows[e.row]
  const y = row ? row.y : e.row * ROW_H
  if (e.kind === 'row' || !row) return { x: 0, y, w: HEADER_W, h: ROW_H }
  const key = elementKey(e)
  if (e.kind === 'bar') {
    const b = row.bars.find(x => elementKey(x.el) === key)
    return b ? { x: b.x, y: y + BAR_TOP, w: b.w, h: BAR_H } : { x: 0, y, w: HEADER_W, h: ROW_H }
  }
  const c = row.chips.find(x => elementKey(x.el) === key)
  return c ? { x: c.x, y: y + CHIP_TOP, w: c.w, h: CHIP_H } : { x: 0, y, w: HEADER_W, h: ROW_H }
}

/** Content coordinates; the header column (x < HEADER_W) answers the row. */
export function hitTest(layout: SequenceLayout, x: number, y: number): SeqElement | null {
  const r = Math.floor(y / ROW_H)
  const row = layout.rows[r]
  if (!row || y < 0) return null
  const ly = y - row.y
  if (ly < BAR_TOP || ly >= CHIP_TOP + CHIP_H) return null
  if (x < HEADER_W) return x >= 0 ? { kind: 'row', row: r } : null
  if (ly < BAR_TOP + BAR_H) return row.bars.find(b => x >= b.x && x < b.x + b.w)?.el ?? null
  if (ly >= CHIP_TOP) return row.chips.find(c => x >= c.x && x < c.x + c.w)?.el ?? null
  return null
}

/** The row header, then bars and chips left to right (a bar before the chip it starts over). */
export function elementOrder(layout: SequenceLayout, row: number): SeqElement[] {
  const r = layout.rows[row]
  if (!r) return []
  const items = [
    ...r.bars.map(b => ({ x: b.x, rank: 0, el: b.el })),
    ...r.chips.map(c => ({ x: c.x, rank: 1, el: c.el })),
  ].sort((a, b) => a.x - b.x || a.rank - b.rank)
  return [{ kind: 'row', row }, ...items.map(i => i.el)]
}

const isChipLike = (e: SeqElement) => e.kind === 'chip' || e.kind === 'fold'

export function moveFocus(layout: SequenceLayout, current: SeqElement,
  key: 'ArrowLeft' | 'ArrowRight' | 'ArrowUp' | 'ArrowDown' | 'Home' | 'End'): SeqElement {
  const order = elementOrder(layout, current.row)
  if (order.length === 0) return current
  const k = elementKey(current)
  const at = Math.max(0, order.findIndex(e => elementKey(e) === k))
  switch (key) {
    case 'Home': return order[0]
    case 'End': return order[order.length - 1]
    case 'ArrowLeft': return order[Math.max(0, at - 1)]
    case 'ArrowRight': return order[Math.min(order.length - 1, at + 1)]
  }
  const target = current.row + (key === 'ArrowDown' ? 1 : -1)
  if (target < 0 || target >= layout.rows.length) return current
  if (current.kind === 'row') return { kind: 'row', row: target }
  const r = rectOf(layout, current)
  const cx = r.x + r.w / 2
  const candidates = elementOrder(layout, target).slice(1)
  const sameLayer = candidates.filter(e => isChipLike(e) === isChipLike(current))
  const pool = sameLayer.length > 0 ? sameLayer : candidates
  let best: SeqElement = { kind: 'row', row: target }
  let bestD = Infinity
  for (const e of pool) {
    const o = rectOf(layout, e)
    const d = Math.abs(o.x + o.w / 2 - cx)
    if (d < bestD) { best = e; bestD = d }
  }
  return best
}
