/**
 * Ordinal layout of SOL example sequences (Motif-style): one row per entity, equal-width event chips,
 * header bars over each pattern-element segment. Order matters, proportions do not: a chip's x is its
 * slot index × chip width, never a time. Pure, no DOM.
 */
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_NEUTRAL, type SolTagColor } from '../sol-colors'
import { compactDuration, duration } from './streamDraw'

export interface SeqMetrics {
  chipW: number; chipGap: number; chipH: number; barH: number; barTop: number; chipTop: number
  rowH: number; headerW: number; foldW: number; labels: boolean
}
export const CHIP_METRICS: SeqMetrics = {
  chipW: 64, chipGap: 2, chipH: 22, barH: 14, barTop: 2, chipTop: 18, rowH: 44, headerW: 120, foldW: 2 * 64 + 2,
  labels: true,
}
export const BARCODE_METRICS: SeqMetrics = {
  chipW: 6, chipGap: 1, chipH: 8, barH: 3, barTop: 1, chipTop: 5, rowH: 14, headerW: 120, foldW: 13, labels: false,
}
export type SeqView = 'replayed' | 'recorded'
/** `full`: every event; `fold`: long leading/trailing untagged runs fold; `align`: first tags share a column; `both`. */
export type LayoutMode = 'full' | 'fold' | 'align' | 'both'
export type SeqEdge = 'prefix' | 'suffix'
/** An edge run folds when the events it would hide exceed this. */
export const FOLD_MIN = 3
/** `both`: events kept visible just before the first tag. */
export const CONTEXT = 2
export interface LayoutOptions {
  view?: SeqView; metrics?: SeqMetrics; rows?: number[]
  /** Default `full`. */
  mode?: LayoutMode
  /** Edges the user unfolded (all rows). */
  openEdges?: ReadonlySet<SeqEdge>
}

export const CHIP_W = CHIP_METRICS.chipW, CHIP_GAP = CHIP_METRICS.chipGap, CHIP_H = CHIP_METRICS.chipH
export const BAR_H = CHIP_METRICS.barH, ROW_H = CHIP_METRICS.rowH, HEADER_W = CHIP_METRICS.headerW

/** Top of the bar band and of the chip band, relative to the row's y. Rows keep a 4 px gutter below. */
export const BAR_TOP = CHIP_METRICS.barTop
export const CHIP_TOP = CHIP_METRICS.chipTop

export type SeqElement =
  | { kind: 'row'; row: number }
  /** `piece`: set on the second and later bars of a segment a removed record split (the run's first recorded index). */
  | { kind: 'bar'; row: number; segment: number; piece?: number }
  | { kind: 'chip'; row: number; segment: number; index: number; recorded?: number }
  /** `piece`: as for bars, set on the second and later folds of a segment a removed record split.
   *  `edge`: a folded leading (prefix) or trailing (suffix) untagged run; its `segment` is -1. */
  | { kind: 'fold'; row: number; segment: number; piece?: number; edge?: SeqEdge }

export interface LaidChip {
  x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; tip: string
  /** The accessible list item's label. */
  ariaLabel: string
  /** Recorded view: no reshaped copy of this record exists. */
  removed: boolean
}
export interface LaidBar { x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; ariaLabel: string }
/** `example` is the example index the row shows; `y` follows its position in the laid list. */
export interface LaidRow { y: number; example: number; entityId: string; bars: LaidBar[]; chips: LaidChip[] }
/** `alignX`: the shared first-tag column (content x), null when the mode doesn't align or no row has a visible tag. */
export interface SequenceLayout { rows: LaidRow[]; width: number; height: number; metrics: SeqMetrics; alignX: number | null }

export function elementKey(e: SeqElement): string {
  switch (e.kind) {
    case 'row': return `row:${e.row}`
    case 'bar': return `bar:${e.row}:${e.segment}${e.piece !== undefined ? `:p${e.piece}` : ''}`
    case 'chip': return `chip:${e.row}:${e.segment}:${e.index}${e.recorded !== undefined ? `:r${e.recorded}` : ''}`
    case 'fold':
      return `fold:${e.row}:${e.segment}${e.piece !== undefined ? `:p${e.piece}` : ''}${e.edge ? `:e${e.edge}` : ''}`
  }
}

const segmentName = (s: SolSegment) => (s.kind === 'tag' && s.label ? s.label : s.kind)
const colourOf = (s: SolSegment | undefined, tagColors: Record<string, SolTagColor>) =>
  s && s.kind === 'tag' && s.label ? tagColors[s.label] ?? SOL_NEUTRAL : SOL_NEUTRAL
const timing = (s: SolSegment) => `${compactDuration(s.originalMs)} → ${compactDuration(s.replayedMs)}`

function chipTip(event: string, ts: string | undefined, prevTs: string | undefined): string {
  let tip = ts ? `${event} · ${ts}` : event
  const prev = Date.parse(prevTs ?? '')
  const cur = Date.parse(ts ?? '')
  if (Number.isFinite(prev) && Number.isFinite(cur)) tip += ` · dt +${duration(cur - prev)}`
  return tip
}

interface Cell {
  event: string; ts: string | undefined; prevTs: string | undefined
  cover: number; index: number; recorded?: number; removed: boolean
}

function cellsOf(ex: SolSequenceExample, view: SeqView): Cell[] {
  const n = ex.events.length
  // The segment covering each returned event (-1: none, drawn neutral).
  const cover = new Array<number>(n).fill(-1)
  ex.segments.forEach((s, si) => {
    for (let i = Math.max(0, s.from); i < Math.min(n, s.to); i++) cover[i] = si
  })
  if (view === 'replayed') {
    return ex.events.map((event, i) => ({
      event, ts: ex.timestamps[i], prevTs: i > 0 ? ex.timestamps[i - 1] : undefined, cover: cover[i], index: i,
      removed: false,
    }))
  }
  const rec = ex.recorded ?? []
  const first = new Array<number>(rec.length).fill(-1)
  ;(ex.sources ?? []).forEach((j, i) => {
    if (j !== null && j >= 0 && j < rec.length && first[j] < 0 && i < n) first[j] = i
  })
  return rec.map((r, j) => {
    const i = first[j]
    // `recordedKept` covers every reshaped event, past the cap too: a kept record with no shown copy
    // (index -1) is drawn as kept. Without the flag (an older payload) only shown copies count.
    const kept = ex.recordedKept?.[j]
    return {
      event: r.event, ts: r.ts, prevTs: j > 0 ? rec[j - 1].ts : undefined, cover: i >= 0 ? cover[i] : -1,
      index: i, recorded: j, removed: kept === undefined ? i < 0 : !kept,
    }
  })
}

export function layoutSequences(examples: SolSequenceExample[], tagColors: Record<string, SolTagColor>,
  folded: ReadonlySet<number>, opts: LayoutOptions = {}): SequenceLayout {
  const m = opts.metrics ?? CHIP_METRICS
  const view = opts.view ?? 'replayed'
  const step = m.chipW + m.chipGap
  const order = opts.rows ?? examples.map((_, i) => i)
  const mode = opts.mode ?? 'full'
  const folding = mode === 'fold' || mode === 'both'
  const aligning = mode === 'align' || mode === 'both'
  const open = opts.openEdges ?? new Set<SeqEdge>()
  let width = 0
  const rows: LaidRow[] = []
  /** Per laid row: x of its first tag chip (null: no visible tag) and its right end. */
  const tagXs: (number | null)[] = []
  const ends: number[] = []
  order.forEach((r, pos) => {
    const ex = examples[r]
    if (!ex) return
    const cells = cellsOf(ex, view)
    const n = cells.length
    const chips: LaidChip[] = []
    const bars: LaidBar[] = []
    let x = m.headerW
    let i = 0
    const barred = new Set<number>()
    const folds = new Set<number>()
    // The leading and trailing untagged runs: cells before the first / after the last tag-covered cell.
    const isTag = (c: Cell) => ex.segments[c.cover]?.kind === 'tag'
    const ft = cells.findIndex(isTag)
    let lt = -1
    for (let k = n - 1; k >= 0 && ft >= 0; k--) if (isTag(cells[k])) { lt = k; break }
    const prefixEnd = folding && ft >= 0 && !open.has('prefix') && ft - (mode === 'both' ? Math.min(CONTEXT, ft) : 0) > FOLD_MIN
      ? ft - (mode === 'both' ? Math.min(CONTEXT, ft) : 0) : 0
    // Only a run of prefix/suffix (or uncovered) cells is an edge: past the event cap the trailing run can be a gap
    // whose closing tag wasn't returned, and that stays a gap (its own fold, its own menu).
    const edgeOnly = (kind: SeqEdge, from: number, to: number) => {
      for (let k = from; k < to; k++) { const sk = ex.segments[cells[k].cover]?.kind; if (sk !== undefined && sk !== kind) return false }
      return true
    }
    const suffixFrom = folding && lt >= 0 && !open.has('suffix') && n - lt - 1 > FOLD_MIN && edgeOnly('suffix', lt + 1, n) ? lt + 1 : n
    const edgeFold = (edge: SeqEdge, from: number, to: number) => {
      const count = to - from
      const span = Date.parse(cells[to - 1].ts ?? '') - Date.parse(cells[from].ts ?? '')
      const events = `${count} ${count === 1 ? 'event' : 'events'}`
      const label = Number.isFinite(span) ? `⋯ ${events} · ${compactDuration(span)}` : `⋯ ${events}`
      chips.push({
        x, w: m.foldW, label, colour: SOL_NEUTRAL, el: { kind: 'fold', row: r, segment: -1, edge }, tip: label,
        ariaLabel: `folded ${edge}, ${events}, entity ${ex.entityId}`, removed: false,
      })
      x += m.foldW + m.chipGap
    }
    let tagX: number | null = null
    if (prefixEnd > 0) { edgeFold('prefix', 0, prefixEnd); i = prefixEnd }
    while (i < n) {
      if (i === suffixFrom) { edgeFold('suffix', i, n); break }
      const si = cells[i].cover
      const s = ex.segments[si]
      if (s && s.element !== null && s.kind === 'gap' && folded.has(s.element)) {
        const piece = cells[i].recorded ?? cells[i].index
        let end = i
        while (end < n && cells[end].cover === si) end++
        // Replayed: the whole segment, past the cap too. Recorded: the recorded chips this fold hides.
        const count = view === 'recorded' ? end - i : s.count
        const events = `${count} ${count === 1 ? 'event' : 'events'}`
        const label = `⋯ ${events} · ${timing(s)}`
        chips.push({
          x, w: m.foldW, label, colour: SOL_NEUTRAL,
          el: folds.has(si) ? { kind: 'fold', row: r, segment: si, piece } : { kind: 'fold', row: r, segment: si },
          tip: label,
          ariaLabel: `folded gap, ${events}, ${timing(s)}, entity ${ex.entityId}`, removed: false,
        })
        folds.add(si)
        x += m.foldW + m.chipGap
        i = end
        continue
      }
      const start = x
      const runFirst = cells[i].recorded ?? cells[i].index
      do {
        const c = cells[i]
        if (i === ft) tagX = x
        const el: SeqElement = { kind: 'chip', row: r, segment: si, index: c.index }
        if (c.recorded !== undefined) el.recorded = c.recorded
        chips.push({
          x, w: m.chipW, label: c.event, colour: colourOf(s, tagColors), el, tip: chipTip(c.event, c.ts, c.prevTs),
          ariaLabel: `${c.event}, step ${i + 1} of ${n}, entity ${ex.entityId}${c.removed ? ', removed by the query' : ''}`,
          removed: c.removed,
        })
        x += step
        i++
      } while (i < n && i !== suffixFrom && cells[i].cover === si)
      if (s) {
        bars.push({
          x: start, w: x - m.chipGap - start, label: segmentName(s), colour: colourOf(s, tagColors),
          el: barred.has(si) ? { kind: 'bar', row: r, segment: si, piece: runFirst } : { kind: 'bar', row: r, segment: si },
          ariaLabel: `${segmentName(s)}, ${s.count} events, ${timing(s)}`,
        })
        barred.add(si)
      }
    }
    width = Math.max(width, x)
    rows.push({ y: pos * m.rowH, example: r, entityId: ex.entityId, bars, chips })
    tagXs.push(tagX)
    ends.push(x)
  })
  let alignX: number | null = null
  if (aligning) {
    for (const t of tagXs) if (t !== null) alignX = Math.max(alignX ?? t, t)
    if (alignX !== null) {
      rows.forEach((row, k) => {
        const t = tagXs[k]
        if (t === null || t === alignX) return
        const d = alignX! - t
        row.chips.forEach(c => { c.x += d })
        row.bars.forEach(b => { b.x += d })
        width = Math.max(width, ends[k] + d)
      })
    }
  }
  return { rows, width, height: rows.length * m.rowH, metrics: m, alignX }
}

const rowOf = (layout: SequenceLayout, example: number) => layout.rows.find(r => r.example === example)

export function rectOf(layout: SequenceLayout, e: SeqElement): { x: number; y: number; w: number; h: number } {
  const m = layout.metrics
  const row = rowOf(layout, e.row)
  // A row that is not laid (filtered out) sits where it would be laid: after the laid rows of lower examples.
  const y = row ? row.y : layout.rows.filter(x => x.example < e.row).length * m.rowH
  if (e.kind === 'row' || !row) return { x: 0, y, w: m.headerW, h: m.rowH }
  const key = elementKey(e)
  if (e.kind === 'bar') {
    const b = row.bars.find(x => elementKey(x.el) === key)
    return b ? { x: b.x, y: y + m.barTop, w: b.w, h: m.barH } : { x: 0, y, w: m.headerW, h: m.rowH }
  }
  const c = row.chips.find(x => elementKey(x.el) === key)
  return c ? { x: c.x, y: y + m.chipTop, w: c.w, h: m.chipH } : { x: 0, y, w: m.headerW, h: m.rowH }
}

/** Content coordinates; the header column (x < headerW) answers the row. */
export function hitTest(layout: SequenceLayout, x: number, y: number): SeqElement | null {
  const m = layout.metrics
  const row = layout.rows[Math.floor(y / m.rowH)]
  if (!row || y < 0) return null
  const ly = y - row.y
  if (ly < m.barTop || ly >= m.chipTop + m.chipH) return null
  if (x < m.headerW) return x >= 0 ? { kind: 'row', row: row.example } : null
  if (ly < m.barTop + m.barH) return row.bars.find(b => x >= b.x && x < b.x + b.w)?.el ?? null
  if (ly >= m.chipTop) return row.chips.find(c => x >= c.x && x < c.x + c.w)?.el ?? null
  return null
}

/** The row header, then bars and chips left to right (a bar before the chip it starts over). */
export function elementOrder(layout: SequenceLayout, row: number): SeqElement[] {
  const r = rowOf(layout, row)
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
  const pos = layout.rows.findIndex(r => r.example === current.row)
  const tpos = pos + (key === 'ArrowDown' ? 1 : -1)
  if (pos < 0 || tpos < 0 || tpos >= layout.rows.length) return current
  const target = layout.rows[tpos].example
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
