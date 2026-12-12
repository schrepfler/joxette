// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737,
// and engine/src/lib.rs for pick/visible), Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: pure TypeScript; server-side density chunks replace the WASM engine's binning.
import type { StreamEvent } from '../../api/streamTimeline'

export const AXIS_H = 28                 // index.html 662
export const BIN_PX = 4                  // index.html 993: one density bar every 4 px
export const EVENT_MODE_MAX = 2000       // spec; StreamView used 3000 (index.html 661)
export const LIVE_HYSTERESIS = 0.8       // index.html 1007
export const MAX_LANES = 50
export const CHUNK_BUCKETS = 500
export const EDGE_MARGIN = 0.25
export const LANE_H_MIN = 44             // index.html 867-871
export const LANE_H_MAX = 76
export const LANE_H_COMPACT = 26
export const STEP_LADDER_S = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400] as const

export interface View { t0: number; t1: number }
export interface SpanLimits { minMs: number; maxMs: number }

// ---- time ↔ x (index.html 841-843) ------------------------------------------------
export const msPerPx = (v: View, w: number): number => (v.t1 - v.t0) / Math.max(1, w)
export const timeAt = (x: number, v: View, w: number): number => v.t0 + x * msPerPx(v, w)
export const xAt = (t: number, v: View, w: number): number => (t - v.t0) / msPerPx(v, w)

/** index.html 874-886: zoom by `factor` keeping the time under `anchorX` in place. */
export function zoomView(v: View, factor: number, anchorX: number, width: number, limits: SpanLimits): View {
  if (!Number.isFinite(factor) || !Number.isFinite(v.t0) || !Number.isFinite(v.t1)) return v
  const anchor = timeAt(anchorX, v, width)
  const span = Math.min(limits.maxMs, Math.max(limits.minMs, (v.t1 - v.t0) * factor))
  const t0 = anchor - (anchorX / Math.max(1, width)) * span
  return { t0, t1: t0 + span }
}

/** index.html 1842-1843: a drag of `dxPx` to the left moves the view later. */
export function panView(v: View, dxPx: number, width: number): View {
  const shift = dxPx * msPerPx(v, width)
  return { t0: v.t0 + shift, t1: v.t1 + shift }
}

/** index.html 1824: wheel delta → zoom factor. */
export const wheelFactor = (deltaY: number): number => (Number.isFinite(deltaY) ? Math.exp(deltaY * 0.0018) : 1)

/** index.html 867-871: rows share the height within limits; compact rows are as small as stays readable. */
export function laneHeight(heightPx: number, laneCount: number, compact: boolean): number {
  if (compact) return LANE_H_COMPACT
  return Math.max(LANE_H_MIN, Math.min(LANE_H_MAX, Math.floor((heightPx - AXIS_H) / Math.max(1, laneCount))))
}

// ---- steps and chunks --------------------------------------------------------------
/** About one bucket every BIN_PX pixels, rounded up to the ladder. */
export function chooseStreamStep(spanMs: number, widthPx: number): number {
  const wanted = spanMs / 1000 / Math.max(1, widthPx / BIN_PX)
  for (const s of STEP_LADDER_S) if (s >= wanted) return s
  return STEP_LADDER_S[STEP_LADDER_S.length - 1]
}

export const chunkWidthMs = (step: number): number => step * 1000 * CHUNK_BUCKETS
export const chunkStartFor = (tMs: number, step: number): number => Math.floor(tMs / chunkWidthMs(step)) * chunkWidthMs(step)

/** End of a chunk request; the chunk holding now stops at the bucket after now. */
export function chunkEndFor(chunkStart: number, step: number, nowMs: number): number {
  const end = chunkStart + chunkWidthMs(step)
  if (nowMs >= end) return end
  const bucket = step * 1000
  return Math.max(chunkStart + bucket, Math.ceil(nowMs / bucket) * bucket)
}

/** Chunk starts covering [fromMs, toMs) up to now, plus the neighbour chunk near an edge. */
export function streamChunks(fromMs: number, toMs: number, step: number, nowMs: number): number[] {
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || fromMs > nowMs) return []
  const w = chunkWidthMs(step)
  const end = Math.max(fromMs + 1, Math.min(toMs, nowMs))
  const starts: number[] = []
  for (let s = chunkStartFor(fromMs, step); s < end; s += w) starts.push(s)
  const first = starts[0]
  if (fromMs - first < w * EDGE_MARGIN) starts.unshift(first - w)
  const last = starts[starts.length - 1]
  if (last + w - end < w * EDGE_MARGIN && last + w <= nowMs) starts.push(last + w)
  return starts
}

// ---- lanes (index.html 2373-2379, 2493-2513) ------------------------------------------
export interface LaneTotal { lane: string; total: number }
export interface LaneOrderState { pinned: string[]; hidden: string[]; order: string[] }

const cmp = (a: number, b: number): number => (a < b ? -1 : a > b ? 1 : 0)
/** Code-unit order, matching DuckDB's binary collation (not locale-aware). */
const cmpStr = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0)

/**
 * Pinned first (in pin order), then the manual order, then the automatic order `auto` (see
 * stableLaneOrder) when given, else count, then name; hidden removed.
 */
export function orderLanes(lanes: LaneTotal[], s: LaneOrderState, auto?: string[]): string[] {
  const hidden = new Set(s.hidden)
  const pin = new Map(s.pinned.map((l, i) => [l, i]))
  const manual = new Map(s.order.map((l, i) => [l, i]))
  const automatic = new Map((auto ?? []).map((l, i) => [l, i]))
  const totals = new Map(lanes.map(l => [l.lane, l.total]))
  for (const p of s.pinned) if (!totals.has(p)) totals.set(p, 0)
  return [...totals.keys()]
    .filter(l => !hidden.has(l))
    .sort((a, b) =>
      cmp(pin.get(a) ?? Infinity, pin.get(b) ?? Infinity)
      || cmp(manual.get(a) ?? Infinity, manual.get(b) ?? Infinity)
      || cmp(automatic.get(a) ?? Infinity, automatic.get(b) ?? Infinity)
      || cmp(totals.get(b) ?? 0, totals.get(a) ?? 0)
      || cmpStr(a, b))
}

/**
 * P6: the automatic lane order, stable while the window changes. Lanes of `previous` that are still
 * present keep their places; new lanes follow, by count (most first) then name; lanes no longer present
 * are dropped. Start from `[]` (a new source or lane dimension) to order purely by count.
 */
export function stableLaneOrder(previous: readonly string[], lanes: readonly LaneTotal[]): string[] {
  const present = new Set(lanes.map(l => l.lane))
  const kept = previous.filter(l => present.has(l))
  const known = new Set(kept)
  const added = lanes.filter(l => !known.has(l.lane))
    .sort((a, b) => cmp(b.total, a.total) || cmpStr(a.lane, b.lane))
    .map(l => l.lane)
  return [...kept, ...added]
}

export function capLanes(ordered: string[], max = MAX_LANES): { visible: string[]; overflow: string[] } {
  return { visible: ordered.slice(0, max), overflow: ordered.slice(max) }
}

/**
 * The lanes the page shows for these totals: pins, hidden lanes and the manual order applied, the rest in the P6 automatic
 * order continued from `previousAuto`, capped by `capLanes`. The stream timeline draws exactly these, and the density
 * keep set is taken from them.
 */
export function shownLanes(lanes: LaneTotal[], s: LaneOrderState, previousAuto: readonly string[]): string[] {
  return capLanes(orderLanes(lanes, s, stableLaneOrder(previousAuto, lanes))).visible
}

/** The order after dragging `lane` before `before` (null: to the end). */
export function moveLane(order: string[], lane: string, before: string | null): string[] {
  const rest = order.filter(l => l !== lane)
  const at = before === null ? rest.length : rest.indexOf(before)
  rest.splice(at < 0 ? rest.length : at, 0, lane)
  return rest
}

/**
 * The shortest manual order that still yields `target`: the smallest prefix of it that `resolve` (the ordering
 * with that manual order) turns back into `target`. Lanes the user did not need to move are left to the
 * automatic order, which keeps the URL short.
 */
export function minimalManualOrder(target: readonly string[], resolve: (manual: string[]) => string[]): string[] {
  for (let k = 0; k < target.length; k++) {
    const manual = target.slice(0, k)
    const got = resolve(manual)
    if (target.every((l, i) => got[i] === l)) return manual
  }
  return [...target]
}

// ---- density vs events (index.html 1000-1008) ------------------------------------------
/** A live view near the limit would flip back and forth, so it returns to events only clearly below it. */
export function wantsEvents(visibleTotal: number, wasEvents: boolean, live: boolean): boolean {
  const factor = live && !wasEvents ? LIVE_HYSTERESIS : 1
  return visibleTotal <= EVENT_MODE_MAX * factor
}

/** Marks only while they would not overlap: at most one every BIN_PX pixels in the lane. */
export function laneMode(laneCountInView: number, widthPx: number, globalEvents: boolean, eventsReady: boolean): 'events' | 'density' {
  return globalEvents && eventsReady && laneCountInView <= widthPx / BIN_PX ? 'events' : 'density'
}

/** index.html 982-985. */
export function niceCeil(n: number): number {
  if (n <= 0) return 1
  const power = Math.pow(10, Math.floor(Math.log10(n)))
  const lead = n / power
  return (lead <= 1 ? 1 : lead <= 2 ? 2 : lead <= 5 ? 5 : 10) * power
}

// ---- events -----------------------------------------------------------------------------
/*
 * Immutability contract: a StreamEvent is never mutated after it is received (from a page, a chunk or
 * follow). Its derived times are cached per object below (WeakMap), as are draw caches elsewhere; a
 * changed event must be a new object.
 */
export const eventKey = (e: Pick<StreamEvent, 'topic' | 'partition' | 'offset'>): string => `${e.topic}:${e.partition}:${e.offset}`

const timeCache = new WeakMap<StreamEvent, number>()
/** Epoch ms of the event's producer timestamp; computed once per event. */
export function eventTime(e: StreamEvent): number {
  let t = timeCache.get(e)
  if (t === undefined) {
    t = Date.parse(e.timestamp)
    timeCache.set(e, t)
  }
  return t
}

const microsCache = new WeakMap<StreamEvent, number>()
/** Whole microseconds since the epoch, from the ISO instant (fraction of 0-9 digits, truncated to 6); computed once per event. */
export function eventMicros(e: StreamEvent): number {
  let us = microsCache.get(e)
  if (us === undefined) {
    const frac = /\.(\d+)/.exec(e.timestamp)?.[1] ?? ''
    const whole = Date.parse(e.timestamp.replace(/\.\d+/, ''))
    us = whole * 1000 + Number(frac.padEnd(6, '0').slice(0, 6))
    microsCache.set(e, us)
  }
  return us
}

export function compareEvents(a: StreamEvent, b: StreamEvent): number {
  return cmp(eventMicros(a), eventMicros(b)) || cmpStr(a.topic, b.topic) || cmp(a.partition, b.partition) || cmp(a.offset, b.offset)
}

/** De-duplicated by key (a later list wins) and time-sorted. */
export function mergeEvents(lists: StreamEvent[][]): StreamEvent[] {
  const byKey = new Map<string, StreamEvent>()
  for (const list of lists) for (const e of list) byKey.set(eventKey(e), e)
  return [...byKey.values()].sort(compareEvents)
}

/**
 * Linear merge of two time-sorted lists; an event in both (same key, so equal under compareEvents) is taken from `b`,
 * unless `preferA(a, b)` says otherwise.
 */
export function mergeSortedEvents(a: StreamEvent[], b: StreamEvent[],
  preferA?: (a: StreamEvent, b: StreamEvent) => boolean): StreamEvent[] {
  if (b.length === 0) return a
  if (a.length === 0) return b
  const out: StreamEvent[] = new Array(a.length + b.length)
  let i = 0
  let j = 0
  let n = 0
  while (i < a.length && j < b.length) {
    const c = compareEvents(a[i], b[j])
    if (c < 0) out[n++] = a[i++]
    else if (c > 0) out[n++] = b[j++]
    else if (preferA?.(a[i], b[j])) { out[n++] = a[i++]; j++ }
    else { out[n++] = b[j++]; i++ }
  }
  while (i < a.length) out[n++] = a[i++]
  while (j < b.length) out[n++] = b[j++]
  out.length = n
  return out
}

/** The events of a time-sorted list with `t0 <= time < t1`, by binary search. */
export function eventsInRange(sorted: StreamEvent[], t0: number, t1: number): StreamEvent[] {
  const first = (t: number) => {
    let lo = 0
    let hi = sorted.length
    while (lo < hi) {
      const mid = (lo + hi) >> 1
      if (eventTime(sorted[mid]) < t) lo = mid + 1
      else hi = mid
    }
    return lo
  }
  const lo = first(t0)
  const hi = Math.max(lo, first(t1))
  return lo === 0 && hi === sorted.length ? sorted : sorted.slice(lo, hi)
}

/** A pushed event with the time it reached the browser (not its producer timestamp) and its arrival number (increasing). */
export interface LiveEntry { event: StreamEvent; arrivedAt: number; seq: number }

/**
 * The live buffer in time order, kept incrementally. The buffer is append-only in arrival order (`seq`
 * increasing) apart from dropping a prefix when it is capped; any other change (a prune) replaces the
 * array. So an update sorts only the new tail and merges it in, instead of sorting everything again.
 */
export class SortedLiveEvents {
  private buf: LiveEntry[] | null = null
  private lastSeq = -Infinity
  private sorted: LiveEntry[] = []
  private out: StreamEvent[] = []

  update(buf: LiveEntry[]): StreamEvent[] {
    const byTime = (x: LiveEntry, y: LiveEntry) => compareEvents(x.event, y.event)
    if (buf !== this.buf) {
      this.buf = buf
      this.sorted = [...buf].sort(byTime)
    } else {
      const minSeq = buf.length ? buf[0].seq : Infinity
      if (this.sorted.length && this.sorted.some(l => l.seq < minSeq)) this.sorted = this.sorted.filter(l => l.seq >= minSeq)
      let from = buf.length
      while (from > 0 && buf[from - 1].seq > this.lastSeq) from--
      const tail = buf.slice(from).sort(byTime)
      if (tail.length === 0 && this.out.length === this.sorted.length) return this.out
      const merged: LiveEntry[] = []
      let i = 0
      let j = 0
      while (i < this.sorted.length && j < tail.length) merged.push(byTime(this.sorted[i], tail[j]) <= 0 ? this.sorted[i++] : tail[j++])
      while (i < this.sorted.length) merged.push(this.sorted[i++])
      while (j < tail.length) merged.push(tail[j++])
      this.sorted = merged
    }
    this.lastSeq = buf.length ? buf[buf.length - 1].seq : this.lastSeq
    this.out = this.sorted.map(l => l.event)
    return this.out
  }
}

/** engine/src/lib.rs `pick`: the event of one lane nearest to `t`, within `toleranceMs`. */
export function nearestEvent(sortedLaneEvents: StreamEvent[], t: number, toleranceMs: number): StreamEvent | null {
  let lo = 0
  let hi = sortedLaneEvents.length
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (eventTime(sortedLaneEvents[mid]) < t) lo = mid + 1
    else hi = mid
  }
  let best: StreamEvent | null = null
  let bestDistance = Infinity
  for (const i of [lo - 1, lo]) {
    const e = sortedLaneEvents[i]
    if (!e) continue
    const d = Math.abs(eventTime(e) - t)
    if (d <= toleranceMs && d < bestDistance) {
      best = e
      bestDistance = d
    }
  }
  return best
}

/** ← → : the previous / next event across lanes in time order. A null key starts at the ends; an unknown key returns null. */
export function nextEvent(sorted: StreamEvent[], selectedKey: string | null, dir: 1 | -1): StreamEvent | null {
  if (sorted.length === 0) return null
  if (selectedKey === null) return dir > 0 ? sorted[0] : sorted[sorted.length - 1]
  const i = sorted.findIndex(e => eventKey(e) === selectedKey)
  if (i < 0) return null
  return sorted[i + dir] ?? null
}

/**
 * ↑ ↓ : the event nearest in time in the next lane (in display order) that has one.
 * If `selected.lane` is not in `laneOrder` its index is -1: dir 1 starts from the first lane,
 * and dir -1 has no lane before it, so it returns null.
 */
export function adjacentLaneEvent(sorted: StreamEvent[], selected: StreamEvent, laneOrder: string[], dir: 1 | -1): StreamEvent | null {
  const t = eventTime(selected)
  for (let i = laneOrder.indexOf(selected.lane) + dir; i >= 0 && i < laneOrder.length; i += dir) {
    const lane = sorted.filter(e => e.lane === laneOrder[i])
    if (lane.length === 0) continue
    return nearestEvent(lane, t, Infinity)
  }
  return null
}

// ---- trace (index.html 1596-1607, 1703-1708) ---------------------------------------------
export interface TraceStep { event: StreamEvent; t: number; sinceFirstMs: number; sincePrevMs: number }

export function buildTrace(events: StreamEvent[]): TraceStep[] {
  const sorted = mergeEvents([events])
  const first = sorted.length ? eventTime(sorted[0]) : 0
  return sorted.map((event, i) => {
    const t = eventTime(event)
    return { event, t, sinceFirstMs: t - first, sincePrevMs: i === 0 ? 0 : t - eventTime(sorted[i - 1]) }
  })
}
