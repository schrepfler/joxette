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
  /** Width of one field column, right of the entity column. */
  fieldW: number
}
export const CHIP_METRICS: SeqMetrics = {
  chipW: 64, chipGap: 2, chipH: 22, barH: 14, barTop: 2, chipTop: 18, rowH: 44, headerW: 120, foldW: 2 * 64 + 2,
  labels: true, fieldW: 72,
}
export const BARCODE_METRICS: SeqMetrics = {
  chipW: 6, chipGap: 1, chipH: 8, barH: 3, barTop: 1, chipTop: 5, rowH: 14, headerW: 120, foldW: 13, labels: false, fieldW: 72,
}
export type SeqView = 'replayed' | 'recorded'
/** `full`: every event; `fold`: long leading/trailing untagged runs fold; `align`: first tags share a column; `both`. */
export type LayoutMode = 'full' | 'fold' | 'align' | 'both'
export type SeqEdge = 'prefix' | 'suffix'
/** How the pieces of a `match split` sequence show: not at all, as dividers in the row, or one row per piece. */
export type SplitView = 'off' | 'dividers' | 'rows'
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
  /** Default `dividers`; the Recorded view acts as `off`. */
  split?: SplitView
  /** Colours the events by their name instead of their step's tag. */
  eventColours?: Record<string, SolTagColor>
  /** The field columns, in order (see `fieldColumns`). Default none. */
  fields?: string[]
}

export const CHIP_W = CHIP_METRICS.chipW, CHIP_GAP = CHIP_METRICS.chipGap, CHIP_H = CHIP_METRICS.chipH
export const BAR_H = CHIP_METRICS.barH, ROW_H = CHIP_METRICS.rowH, HEADER_W = CHIP_METRICS.headerW

/** Top of the bar band and of the chip band, relative to the row's y. Rows keep a 4 px gutter below. */
export const BAR_TOP = CHIP_METRICS.barTop
export const CHIP_TOP = CHIP_METRICS.chipTop

/**
 * An element of a laid row. `row` is always the laid row index (`SequenceLayout.rows[row]`); the example it shows is
 * that row's `example`. `occurrence`: a later `match split` occurrence (k ≥ 1); its `segment` is occurrence 0's
 * segment of the same pattern element.
 */
export type SeqElement =
  | { kind: 'row'; row: number }
  /** `piece`: set on the second and later bars of a segment a removed record (or a later occurrence) split (the run's
   *  first recorded index, else its first event index). */
  | { kind: 'bar'; row: number; segment: number; piece?: number; occurrence?: number }
  | { kind: 'chip'; row: number; segment: number; index: number; recorded?: number; occurrence?: number }
  /** `piece`: as for bars, set on the second and later folds of a segment a removed record split.
   *  `edge`: a folded leading (prefix) or trailing (suffix) untagged run; its `segment` is -1. */
  | { kind: 'fold'; row: number; segment: number; piece?: number; edge?: SeqEdge }

/** A step of the sequence model to highlight: a pattern element, or the events before or after the match. */
export type StepHighlight = number | 'prefix' | 'suffix'

export interface LaidChip {
  x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; tip: string
  /** The accessible list item's label. */
  ariaLabel: string
  /** Recorded view: no reshaped copy of this record exists. */
  removed: boolean
  step: StepHighlight | null
}
/**
 * `step` (also on chips): the model step the events belong to, null for none or for a bar or fold over several steps. The
 * runs between `match split` occurrences lie in occurrence 0's suffix segment but are no Suffix: only the events after the
 * last occurrence are.
 * `tag`: the bar is a tag's. `tab`: it carries a label tab; `joinPrev`: it continues the previous tag bar (contiguous,
 * same label), so it gets no tab. Prefix, suffix and gap bars have all three false.
 */
export interface LaidBar {
  x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; ariaLabel: string
  tag: boolean; tab: boolean; joinPrev: boolean; step: StepHighlight | null
}
/** A dashed divider where a piece after the first starts (dividers mode); `label` is its `split_index`. */
export interface LaidDivider { x: number; label: string; tip: string }
/**
 * `example` is the example index the row shows; `y` follows its position in the laid list. `piece`: the piece index in
 * rows mode, else null. `fields`: the example's fields, in rows mode with the piece's merged over them. `more`: the
 * example's `piecesCut` on its last laid row, else 0.
 */
export interface LaidRow {
  y: number; example: number; entityId: string; bars: LaidBar[]; chips: LaidChip[]
  piece: number | null; fields: Record<string, unknown>; dividers: LaidDivider[]; more: number
}
/**
 * `alignX`: the shared first-tag column (content x), null when the mode doesn't align or no row has a visible tag.
 * `fields`: the field columns between the entity column and the events.
 */
export interface SequenceLayout {
  rows: LaidRow[]; width: number; height: number; metrics: SeqMetrics; alignX: number | null; fields: string[]
}

/** The row header's width: the entity column plus the field columns. */
export function rowHeaderW(l: SequenceLayout): number {
  return l.metrics.headerW + l.fields.length * l.metrics.fieldW
}

/** A laid row's identity: its example and, in rows mode, its piece. */
export interface RowRef { example: number; piece: number | null }

/** The laid row at `row` of `from`, in `to`: the same example and piece, else the example's first row; null when gone. */
export function remapRow(from: readonly RowRef[], to: readonly RowRef[], row: number): number | null {
  const r = from[row]
  if (!r) return null
  const same = to.findIndex(x => x.example === r.example && x.piece === r.piece)
  if (same >= 0) return same
  const first = to.findIndex(x => x.example === r.example)
  return first >= 0 ? first : null
}

const effectiveSplit = (opts: Pick<LayoutOptions, 'split' | 'view'>): SplitView =>
  (opts.view ?? 'replayed') === 'recorded' ? 'off' : opts.split ?? 'dividers'

/** The laid rows `layoutSequences` makes for these options, without laying them out. */
export function rowPlan(examples: SolSequenceExample[], opts: Pick<LayoutOptions, 'rows' | 'split' | 'view'> = {}): RowRef[] {
  const rowsMode = effectiveSplit(opts) === 'rows'
  return (opts.rows ?? examples.map((_, i) => i)).flatMap((example): RowRef[] => {
    const ex = examples[example]
    if (!ex) return []
    if (!rowsMode) return [{ example, piece: null }]
    const n = Math.max(1, ex.pieces?.length ?? 0)
    return Array.from({ length: n }, (_, piece) => ({ example, piece }))
  })
}

/** Not field columns: the entity id (the entity column shows it) and internal `#` fields. */
const isColumn = (k: string) => k !== 'entity_id' && !k.startsWith('#')
/**
 * The field columns: every field name of the shown examples (in rows mode their pieces' too), sorted; `split_index`
 * then `split_count` first in rows mode, `split_count` first in dividers mode; at most 4 shown, the rest in `more`.
 */
export function fieldColumns(examples: SolSequenceExample[], split: SplitView): { shown: string[]; more: string[] } {
  const names = new Set<string>()
  for (const ex of examples) {
    for (const k of Object.keys(ex.fields ?? {})) names.add(k)
    if (split === 'rows') for (const p of ex.pieces ?? []) for (const k of Object.keys(p.fields ?? {})) names.add(k)
  }
  // Rows: split_index, split_count first; dividers: split_count first, so it is always a shown column.
  const rank = (k: string) => (split === 'off' ? 2 : split === 'rows' && k === 'split_index' ? 0 : k === 'split_count' ? 1 : 2)
  const all = [...names].filter(isColumn).sort((a, b) => rank(a) - rank(b) || (a < b ? -1 : a > b ? 1 : 0))
  return { shown: all.slice(0, 4), more: all.slice(4) }
}

/** A field value as short text: numbers and booleans as they are, null as `null`. */
export function fieldText(v: unknown): string {
  if (v === null || v === undefined) return 'null'
  return typeof v === 'string' ? v : typeof v === 'object' ? JSON.stringify(v) : String(v)
}

/** `k=v` pairs, `split_index` and `split_count` first. */
function fieldsTip(fields: Record<string, unknown>): string {
  const keys = Object.keys(fields)
  const rank = (k: string) => (k === 'split_index' ? 0 : k === 'split_count' ? 1 : 2)
  return keys.sort((a, b) => rank(a) - rank(b) || (a < b ? -1 : a > b ? 1 : 0)).map(k => `${k}=${fieldText(fields[k])}`).join(', ')
}

export function elementKey(e: SeqElement): string {
  switch (e.kind) {
    case 'row': return `row:${e.row}`
    case 'bar': return `bar:${e.row}:${e.segment}${e.piece !== undefined ? `:p${e.piece}` : ''}${occ(e.occurrence)}`
    case 'chip':
      return `chip:${e.row}:${e.segment}:${e.index}${e.recorded !== undefined ? `:r${e.recorded}` : ''}${occ(e.occurrence)}`
    case 'fold':
      return `fold:${e.row}:${e.segment}${e.piece !== undefined ? `:p${e.piece}` : ''}${e.edge ? `:e${e.edge}` : ''}`
  }
}

/**
 * Segments for the pattern elements that took no events in occurrence 0 (the server drops empty segments) but did in a
 * later `match split` occurrence, one per such element from its first such occurrence, in occurrence order. They follow
 * `ex.segments`: segment index `ex.segments.length + j` is the j-th (see `segmentAt`). Timings are 0 (none is known).
 */
function occurrenceSegments(ex: SolSequenceExample): SolSegment[] {
  const out: SolSegment[] = []
  const have = new Set(ex.segments.map(s => s.element))
  for (const o of ex.occurrences ?? []) {
    if (o.occurrence < 1 || have.has(o.element)) continue
    have.add(o.element)
    out.push({
      kind: o.kind, label: o.label, element: o.element, from: o.from, to: o.to, count: o.to - o.from,
      firstTs: null, lastTs: null, originalMs: 0, replayedMs: 0,
    })
  }
  return out
}

/**
 * The segment a laid element's `segment` index names: `ex.segments[i]`, or past those, a segment made from a later
 * occurrence of an element occurrence 0 has no segment for; undefined when none.
 */
export function segmentAt(ex: SolSequenceExample, i: number): SolSegment | undefined {
  if (i < 0) return undefined
  return i < ex.segments.length ? ex.segments[i] : occurrenceSegments(ex)[i - ex.segments.length]
}

const occ = (k: number | undefined) => (k !== undefined ? `:o${k}` : '')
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
  /** The `match split` occurrence covering this event (0: occurrence 0 or none). */
  occ: number
}

/** `segs`: `ex.segments` then its `occurrenceSegments`. */
function cellsOf(ex: SolSequenceExample, view: SeqView, segs: readonly SolSegment[]): Cell[] {
  const n = ex.events.length
  // The segment covering each returned event (-1: none, drawn neutral).
  const cover = new Array<number>(n).fill(-1)
  ex.segments.forEach((s, si) => {
    for (let i = Math.max(0, s.from); i < Math.min(n, s.to); i++) cover[i] = si
  })
  if (view === 'replayed') {
    // Later occurrences take over the suffix (or gap) events they cover, as their element's occurrence-0 segment (or,
    // for an element occurrence 0 took no events for, its occurrence segment).
    const occ = new Array<number>(n).fill(0)
    for (const o of ex.occurrences ?? []) {
      const si = segs.findIndex(s => s.element === o.element)
      if (si < 0 || o.occurrence < 1) continue
      for (let i = Math.max(0, o.from); i < Math.min(n, o.to); i++) { cover[i] = si; occ[i] = o.occurrence }
    }
    return ex.events.map((event, i) => ({
      event, ts: ex.timestamps[i], prevTs: i > 0 ? ex.timestamps[i - 1] : undefined, cover: cover[i], index: i,
      removed: false, occ: occ[i],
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
      index: i, recorded: j, removed: kept === undefined ? i < 0 : !kept, occ: 0,
    }
  })
}

export function layoutSequences(examples: SolSequenceExample[], tagColors: Record<string, SolTagColor>,
  folded: ReadonlySet<number>, opts: LayoutOptions = {}): SequenceLayout {
  const m = opts.metrics ?? CHIP_METRICS
  const view = opts.view ?? 'replayed'
  const split = effectiveSplit(opts)
  const fields = opts.fields ?? []
  const headerW = m.headerW + fields.length * m.fieldW
  const step = m.chipW + m.chipGap
  const mode = opts.mode ?? 'full'
  const folding = mode === 'fold' || mode === 'both'
  const aligning = mode === 'align' || mode === 'both'
  const open = opts.openEdges ?? new Set<SeqEdge>()
  const plan = rowPlan(examples, opts)
  let width = 0
  const rows: LaidRow[] = []
  /** Per laid row: x of its first tag chip (null: no visible tag) and its right end. */
  const tagXs: (number | null)[] = []
  const ends: number[] = []
  plan.forEach(({ example: r, piece }, pos) => {
    const ex = examples[r]
    const segs = view === 'replayed' ? [...ex.segments, ...occurrenceSegments(ex)] : ex.segments
    const all = cellsOf(ex, view, segs)
    const pc = piece === null ? null : ex.pieces?.[piece]
    // Rows mode: only the piece's events; every index below is local to `cells`.
    const cells = pc ? all.slice(Math.max(0, pc.from), Math.min(all.length, pc.to)) : all
    const n = cells.length
    const total = all.length
    const offset = pc ? Math.max(0, pc.from) : 0
    const chips: LaidChip[] = []
    const bars: LaidBar[] = []
    let x = headerW
    let i = 0
    const barred = new Set<string>()
    const folds = new Set<number>()
    /** Per cell: the x of the chip or fold showing it. */
    const cellX = new Array<number>(n).fill(-1)
    // Steps come from the reshaped events in both views: the Recorded view draws no later occurrences, but its events
    // belong to them all the same.
    const stepSegs = view === 'replayed' ? segs : [...ex.segments, ...occurrenceSegments(ex)]
    const lastEnd = Math.max(0, ...(ex.occurrences ?? []).filter(o => o.occurrence >= 1).map(o => o.to))
    const steps = (view === 'replayed' ? all : cellsOf(ex, 'replayed', stepSegs)).map((c): StepHighlight | null => {
      const s = stepSegs[c.cover]
      if (!s) return null
      if (s.kind === 'suffix') return c.index >= lastEnd ? 'suffix' : null
      return s.kind === 'prefix' ? 'prefix' : s.element
    })
    /** A removed record has no step. */
    const stepOf = (c: Cell): StepHighlight | null => (c.removed ? null : steps[c.index] ?? null)
    /** The one step of the cells in `[from, to)`, null when they have several; cells no segment covers don't count. */
    const commonStep = (from: number, to: number): StepHighlight | null => {
      const found = new Set(cells.slice(from, to).filter(c => c.cover >= 0).map(stepOf))
      return found.size === 1 ? [...found][0] : null
    }
    // The leading and trailing untagged runs: cells before the first / after the last tag-covered cell.
    const isTag = (c: Cell) => segs[c.cover]?.kind === 'tag'
    const ft = cells.findIndex(isTag)
    let lt = -1
    for (let k = n - 1; k >= 0 && ft >= 0; k--) if (isTag(cells[k])) { lt = k; break }
    // Only a run of prefix/suffix (or uncovered) cells is an edge: past the event cap the trailing run can be a gap
    // whose closing tag wasn't returned, and that stays a gap (its own fold, its own menu).
    const edgeOnly = (kind: SeqEdge, from: number, to: number) => {
      for (let k = from; k < to; k++) {
        if (cells[k].occ > 0) return false
        const sk = segs[cells[k].cover]?.kind
        if (sk !== undefined && sk !== kind) return false
      }
      return true
    }
    // The leading run before the first tag (`both`: but its context): its first cells up to the first that isn't of the
    // edge's kind fold, when more than FOLD_MIN. A gap-kind first element (`(a|b)`, `*`) stays out of the fold. In a
    // piece row after the first the run is the suffix of occurrence 0 (the events between two matches): it folds as a
    // suffix edge, opened with the suffix; the longer of the two runs wins, the prefix on a tie.
    const leadEnd = folding && ft >= 0 ? ft - (mode === 'both' ? Math.min(CONTEXT, ft) : 0) : 0
    const edgeRun = (kind: SeqEdge) => {
      let k = 0
      while (k < leadEnd && edgeOnly(kind, k, k + 1)) k++
      return k
    }
    const preRun = edgeRun('prefix'), sufRun = edgeRun('suffix')
    const leadEdge: SeqEdge | null = Math.max(preRun, sufRun) <= FOLD_MIN ? null : preRun >= sufRun ? 'prefix' : 'suffix'
    const leadRun = leadEdge === 'prefix' ? preRun : sufRun
    const prefixEnd = leadEdge !== null && !open.has(leadEdge) ? leadRun : 0
    // The trailing run after the last tag; a tagless piece row of a split example (the tail) is all trailing run, as
    // dividers mode folds it. A tagless row of an unsplit example (unmatched, one piece) never folds.
    const trailFrom = lt >= 0 ? lt + 1 : pc && ft < 0 && (ex.pieces?.length ?? 0) > 1 ? 0 : n
    const suffixFrom = folding && trailFrom < n && !open.has('suffix') && n - trailFrom > FOLD_MIN && edgeOnly('suffix', trailFrom, n)
      ? trailFrom : n
    const edgeFold = (edge: SeqEdge, from: number, to: number, piece?: number) => {
      const count = to - from
      const span = Date.parse(cells[to - 1].ts ?? '') - Date.parse(cells[from].ts ?? '')
      const events = `${count} ${count === 1 ? 'event' : 'events'}`
      const label = Number.isFinite(span) ? `⋯ ${events} · ${compactDuration(span)}` : `⋯ ${events}`
      chips.push({
        x, w: m.foldW, label, colour: SOL_NEUTRAL, el: piece === undefined ? { kind: 'fold', row: pos, segment: -1, edge } : { kind: 'fold', row: pos, segment: -1, piece, edge },
        tip: label,
        ariaLabel: `folded ${edge}, ${events}, entity ${ex.entityId}`, removed: false,
        step: commonStep(from, to),
      })
      cellX.fill(x, from, to)
      x += m.foldW + m.chipGap
    }
    /** The last tag bar laid and the cell after its last one: a tag bar starting there with its label joins it. */
    let lastTag: { label: string; end: number } | null = null
    let tagX: number | null = null
    if (prefixEnd > 0) { edgeFold(leadEdge!, 0, prefixEnd); i = prefixEnd }
    while (i < n) {
      // a second suffix fold in the row (after a leading one) keys apart by its first event
      if (i === suffixFrom) { edgeFold('suffix', i, n, leadEdge === 'suffix' && prefixEnd > 0 ? cells[i].index : undefined); break }
      const si = cells[i].cover
      const k = cells[i].occ
      const s = segs[si]
      const runKey = `${si}:${k}`
      if (s && s.element !== null && s.kind === 'gap' && folded.has(s.element)) {
        const piece = cells[i].recorded ?? cells[i].index
        let end = i
        while (end < n && cells[end].cover === si && cells[end].occ === k) end++
        // Replayed: the whole segment, past the cap too. Recorded or a later occurrence: the chips this fold hides.
        const count = view === 'recorded' || k > 0 ? end - i : s.count
        const events = `${count} ${count === 1 ? 'event' : 'events'}`
        const label = k > 0 ? `⋯ ${events}` : `⋯ ${events} · ${timing(s)}`
        chips.push({
          x, w: m.foldW, label, colour: SOL_NEUTRAL,
          el: folds.has(si) ? { kind: 'fold', row: pos, segment: si, piece } : { kind: 'fold', row: pos, segment: si },
          tip: label,
          ariaLabel: k > 0 ? `folded gap, ${events}, entity ${ex.entityId}` : `folded gap, ${events}, ${timing(s)}, entity ${ex.entityId}`,
          removed: false, step: commonStep(i, end),
        })
        folds.add(si)
        cellX.fill(x, i, end)
        x += m.foldW + m.chipGap
        i = end
        continue
      }
      const start = x
      const first = i
      const runFirst = cells[i].recorded ?? cells[i].index
      do {
        const c = cells[i]
        if (i === ft) tagX = x
        const el: SeqElement = { kind: 'chip', row: pos, segment: si, index: c.index }
        if (c.recorded !== undefined) el.recorded = c.recorded
        if (k > 0) el.occurrence = k
        chips.push({
          x, w: m.chipW, label: c.event, colour: opts.eventColours ? opts.eventColours[c.event] ?? SOL_NEUTRAL : colourOf(s, tagColors), el, tip: chipTip(c.event, c.ts, c.prevTs),
          ariaLabel: `${c.event}, step ${offset + i + 1} of ${total}, entity ${ex.entityId}${c.removed ? ', removed by the query' : ''}`,
          removed: c.removed, step: stepOf(c),
        })
        cellX[i] = x
        x += step
        i++
      } while (i < n && i !== suffixFrom && cells[i].cover === si && cells[i].occ === k)
      if (s) {
        const el: SeqElement = barred.has(runKey)
          ? { kind: 'bar', row: pos, segment: si, piece: runFirst } : { kind: 'bar', row: pos, segment: si }
        if (k > 0) el.occurrence = k
        const tag = s.kind === 'tag'
        const name = segmentName(s)
        const joinPrev = tag && lastTag !== null && lastTag.end === first && lastTag.label === name
        bars.push({
          x: start, w: x - m.chipGap - start, label: name, colour: colourOf(s, tagColors), el,
          ariaLabel: k > 0
            ? `${name}, ${i - first} ${i - first === 1 ? 'event' : 'events'}, occurrence ${k + 1}`
            : `${name}, ${s.count} events, ${timing(s)}`,
          tag, tab: tag && !joinPrev, joinPrev, step: commonStep(first, i),
        })
        if (tag) lastTag = { label: name, end: i }
        barred.add(runKey)
      }
    }
    const dividers: LaidDivider[] = []
    if (split === 'dividers' && (ex.pieces?.length ?? 0) > 1) {
      ex.pieces.forEach((p, q) => {
        if (q === 0 || p.from >= n || cellX[p.from] < 0) return
        const label = p.fields?.split_index !== undefined ? fieldText(p.fields.split_index) : String(q)
        dividers.push({ x: cellX[p.from], label, tip: fieldsTip(p.fields ?? {}) })
      })
    }
    const last = pos === plan.length - 1 || plan[pos + 1].example !== r
    width = Math.max(width, x)
    rows.push({
      y: pos * m.rowH, example: r, entityId: ex.entityId, bars, chips, piece,
      fields: pc ? { ...(ex.fields ?? {}), ...(pc.fields ?? {}) } : { ...(ex.fields ?? {}) },
      dividers, more: last ? ex.piecesCut ?? 0 : 0,
    })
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
        row.dividers.forEach(v => { v.x += d })
        width = Math.max(width, ends[k] + d)
      })
    }
  }
  return { rows, width, height: rows.length * m.rowH, metrics: m, alignX, fields: [...fields] }
}

/** The first laid row showing `example` (rows mode: its first piece), -1 when it isn't laid. */
export function firstRowOf(l: SequenceLayout, example: number): number {
  return l.rows.findIndex(r => r.example === example)
}

export function rectOf(layout: SequenceLayout, e: SeqElement): { x: number; y: number; w: number; h: number } {
  const m = layout.metrics
  const hw = rowHeaderW(layout)
  const row = layout.rows[e.row]
  // A row past the laid ones sits where it would be laid.
  const y = row ? row.y : Math.max(0, e.row) * m.rowH
  if (e.kind === 'row' || !row) return { x: 0, y, w: hw, h: m.rowH }
  const key = elementKey(e)
  if (e.kind === 'bar') {
    const b = row.bars.find(x => elementKey(x.el) === key)
    return b ? { x: b.x, y: y + m.barTop, w: b.w, h: m.barH } : { x: 0, y, w: hw, h: m.rowH }
  }
  const c = row.chips.find(x => elementKey(x.el) === key)
  return c ? { x: c.x, y: y + m.chipTop, w: c.w, h: m.chipH } : { x: 0, y, w: hw, h: m.rowH }
}

/** Content coordinates; the row header (entity and field columns, x < rowHeaderW) answers the row. */
export function hitTest(layout: SequenceLayout, x: number, y: number): SeqElement | null {
  const m = layout.metrics
  const pos = Math.floor(y / m.rowH)
  const row = layout.rows[pos]
  if (!row || y < 0) return null
  const ly = y - row.y
  if (ly < m.barTop || ly >= m.chipTop + m.chipH) return null
  if (x < rowHeaderW(layout)) return x >= 0 ? { kind: 'row', row: pos } : null
  if (ly < m.barTop + m.barH) return row.bars.find(b => x >= b.x && x < b.x + b.w)?.el ?? null
  if (ly >= m.chipTop) return row.chips.find(c => x >= c.x && x < c.x + c.w)?.el ?? null
  return null
}

/** The row header, then bars and chips left to right (a bar before the chip it starts over). `row`: a laid row index. */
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
  // Up/Down: the next laid row (a piece row in rows mode).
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
