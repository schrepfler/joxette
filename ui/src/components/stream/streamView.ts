// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: pure helpers for client-side dim chips, JSON-path chips, keyboard steps and Fit from cassette summaries.
import { cassettesApi } from '../../api/client'
import {
  dimKeyOf, entityTypeOf, NONE_LANE, serverDimmed, streamTimelineApi, StreamUnavailableError,
  type DensityBucket, type FilterChip, type LaneDimension, type StreamEvent, type StreamQueryParams, type StreamSource,
} from '../../api/streamTimeline'
import type { DatasetSummarySelection } from '../DatasetSummaryPanel'
import { resolveWindow, setWindow, timeWindowStore, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { pushView } from '../../stores/streamViewHistory'
import type { CanvasLane } from './StreamCanvas'
import { adjacentLaneEvent, eventKey, eventTime, nextEvent, type View } from './streamLayout'
import { parseDimension, type SelectedRef } from './streamUrlState'

const UNPARSEABLE = Symbol('unparseable')
const previewCache = new WeakMap<StreamEvent, unknown>()
/** The event's preview parsed once (StreamEvent is immutable); UNPARSEABLE for a missing, truncated or non-JSON one. */
function parsedPreview(e: StreamEvent): unknown {
  if (previewCache.has(e)) return previewCache.get(e)
  let node: unknown = UNPARSEABLE
  if (e.preview) {
    try {
      node = JSON.parse(e.preview)
    } catch {
      // a truncated (previews stop at 256 characters) or non-JSON preview cannot answer
    }
  }
  previewCache.set(e, node)
  return node
}

function jsonValue(e: StreamEvent, path: string): string | null | undefined {
  let node = parsedPreview(e)
  if (node === UNPARSEABLE) return undefined
  for (const step of path.slice(1).match(/\.[^.[]+|\[\d+\]/g) ?? []) {
    if (node === null || typeof node !== 'object') return null
    node = step.startsWith('[') ? (node as unknown[])[Number(step.slice(1, -1))] : (node as Record<string, unknown>)[step.slice(1)]
    if (node === undefined) return null
  }
  if (node === null || node === undefined) return null
  return typeof node === 'object' ? JSON.stringify(node) : String(node)
}

/** Does an event match a chip, judged from what the event carries? null when the client cannot tell. */
export function chipMatches(e: StreamEvent, chip: FilterChip, lanesBy: LaneDimension, colourBy: LaneDimension | null): boolean | null {
  const norm = (v: string | null | undefined) => (v === null || v === undefined ? NONE_LANE : v)
  if (chip.key === lanesBy) return e.lane === chip.value
  if (colourBy !== null && chip.key === colourBy) return norm(e.colour) === chip.value
  switch (chip.key) {
    case 'topic': return e.topic === chip.value
    case 'partition': return String(e.partition) === chip.value
    case 'messageType': return norm(e.messageType) === chip.value
    case 'key': return norm(e.key) === chip.value
    default: break
  }
  const type = entityTypeOf(chip.key)
  if (type !== null) {
    // Events carry their first entity route only: another type's route says nothing about this type.
    if (!e.entity) return chip.value === NONE_LANE
    return e.entity.type === type ? e.entity.id === chip.value : null
  }
  if (chip.key.startsWith('json:')) {
    const v = jsonValue(e, chip.key.slice(5))
    return v === undefined ? null : norm(v) === chip.value
  }
  return null
}

/**
 * Dim chips highlight: an event is dimmed when it misses any dim chip. The server's `dimmed`, judged on the full record
 * by exactly these chips, decides; without it (an older event, or one judged by other chips) the client judges what it
 * can from the event, and a chip it cannot judge does not dim.
 */
export function isDimmedBy(dims: FilterChip[], lanesBy: LaneDimension, colourBy: LaneDimension | null): (e: StreamEvent) => boolean {
  const active = dims.filter(c => c.mode === 'dim')
  if (active.length === 0) return () => false
  const key = dimKeyOf(active)
  return e => serverDimmed(e, key) ?? active.some(c => chipMatches(e, c, lanesBy, colourBy) === false)
}

/**
 * Can this dim chip be judged on every event in view? Hide chips are applied by the server and always work, and so
 * does any event the server judged (`dimmed` for the current `chips`). Of the rest, a dim chip works when the client
 * can judge it (`chipMatches` is not null): `never` for a header chip that is neither the lane nor the colour dimension
 * (events do not carry headers); `partial` for a JSON-path chip when some previews cannot be parsed (they are cut at
 * 256 characters), with how many.
 */
export interface DimSupport { support: 'ok' | 'never' | 'partial'; undecided: number; total: number }

export function dimSupport(chip: FilterChip, lanesBy: LaneDimension, colourBy: LaneDimension | null, events: StreamEvent[],
  chips: FilterChip[] = [chip]): DimSupport {
  const ok: DimSupport = { support: 'ok', undecided: 0, total: events.length }
  if (chip.mode !== 'dim' || chip.key === lanesBy || chip.key === colourBy) return ok
  const header = chip.key.startsWith('header:')
  if (!header && !chip.key.startsWith('json:') && !chip.key.startsWith('entity:')) return ok
  const key = dimKeyOf(chips)
  let undecided = 0
  for (const e of events) {
    if (serverDimmed(e, key) === undefined && chipMatches(e, chip, lanesBy, colourBy) === null) undecided++
  }
  if (undecided === 0) return ok
  return { support: header ? 'never' : 'partial', undecided, total: events.length }
}

/** A colour value in view and how many events carry it (events counted in events lanes, bucket shares in density lanes). */
export interface LegendEntry { value: string; count: number }

export function colourLegend(lanes: Pick<CanvasLane, 'mode' | 'events' | 'buckets'>[], view: View, stepSeconds: number): LegendEntry[] {
  const counts = new Map<string, number>()
  const add = (v: string, n: number) => counts.set(v, (counts.get(v) ?? 0) + n)
  const stepMs = stepSeconds * 1000
  for (const lane of lanes) {
    if (lane.mode === 'events') {
      for (const e of lane.events) add(e.colour ?? NONE_LANE, 1)
      continue
    }
    for (const b of lane.buckets) {
      if (b.t + stepMs <= view.t0 || b.t >= view.t1) continue
      for (const [v, n] of Object.entries(b.byColour)) if (n > 0) add(v, n)
    }
  }
  return [...counts].map(([value, count]) => ({ value, count }))
    .sort((a, b) => b.count - a.count || (a.value < b.value ? -1 : a.value > b.value ? 1 : 0))
}

/**
 * A legend click: toggles the dim chip `dim:<dimension>:<value>`, replacing a hide chip on that key and value. Only
 * chips are kept: a panel opened from the legend (`only:<dimension>:<value>`) must not lose its filter to a click.
 */
export function toggleLegendChip(chips: FilterChip[], dimension: LaneDimension, value: string): FilterChip[] {
  const same = (c: FilterChip) => c.key === dimension && c.value === value
  if (chips.some(c => c.mode === 'dim' && same(c))) return chips.filter(c => !(c.mode === 'dim' && same(c)))
  return [...chips.filter(c => !(c.mode === 'hide' && same(c))), { mode: 'dim', key: dimension, value }]
}

/** One object key of a JSON path dimension (the same as streamUrlState's JSON_PATH step). */
const JSON_KEY = /^[A-Za-z_][A-Za-z0-9_-]{0,63}$/

/**
 * A JSON path from object keys (strings) and array indices (numbers; JsonView passes an index as a
 * number only when its container is an array). Null when outside the server's path allowlist: an
 * object key such as "3", "a.b" or "a[0]" is not an identifier, and is never turned into an index.
 */
export function toJsonPath(path: (string | number)[]): string | null {
  let out = '$'
  for (const step of path) {
    if (typeof step === 'number') {
      if (!Number.isInteger(step) || step < 0) return null
      out += `[${step}]`
    } else if (JSON_KEY.test(step)) out += `.${step}`
    else return null
  }
  return parseDimension(`json:${out}`) ? out : null
}

/**
 * Clicking a scalar JSON value in the side panel adds a dim chip for it. Null for objects, odd paths
 * and the empty string (a chip value must be non-empty, and "" is not the "(none)" of a missing value).
 */
export function chipForJsonSelect(path: (string | number)[], value: unknown): FilterChip | null {
  if (value !== null && typeof value === 'object') return null
  if (value === '') return null
  const p = toJsonPath(path)
  return p ? { mode: 'dim', key: `json:${p}` as FilterChip['key'], value: value === null ? NONE_LANE : String(value) } : null
}

const SUMMARY_KEYS: Record<string, FilterChip['key']> = { partition: 'partition', messageType: 'messageType', sourceTopic: 'topic' }
const SUMMARY_DIMENSIONS: Record<string, string> = { partition: 'partition', messageType: 'messageType', topic: 'sourceTopic' }

export function summarySelectionOf(chips: FilterChip[]): DatasetSummarySelection | null {
  const c = chips.find(x => x.mode === 'dim' && SUMMARY_DIMENSIONS[x.key])
  return c ? { dimension: SUMMARY_DIMENSIONS[c.key], value: c.value === NONE_LANE ? null : c.value } : null
}

/** The dataset summary panel drives one dim chip (the old highlight predicate). */
export function toggleSummaryChip(chips: FilterChip[], dimension: string, value: string | null): FilterChip[] {
  const key = SUMMARY_KEYS[dimension]
  if (!key) return chips
  const v = value ?? NONE_LANE
  const rest = chips.filter(c => !(c.mode === 'dim' && SUMMARY_DIMENSIONS[c.key]))
  const same = chips.some(c => c.mode === 'dim' && c.key === key && c.value === v)
  return same ? rest : [...rest, { mode: 'dim', key, value: v }]
}

export interface KeyModifiers { shiftKey: boolean; altKey: boolean; metaKey: boolean; ctrlKey: boolean }

/**
 * ← → ↑ ↓ Esc on the loaded events (time-sorted); undefined: not ours. Any modifier makes the key
 * not ours: the canvas owns Shift+arrows, and the browser and OS own the rest.
 */
export function keyAction(key: string, events: StreamEvent[], selected: StreamEvent | null, laneOrder: string[],
  mods?: KeyModifiers): StreamEvent | null | 'close' | undefined {
  if (mods && (mods.shiftKey || mods.altKey || mods.metaKey || mods.ctrlKey)) return undefined
  switch (key) {
    case 'ArrowRight': return nextEvent(events, selected ? eventKey(selected) : null, 1)
    case 'ArrowLeft': return nextEvent(events, selected ? eventKey(selected) : null, -1)
    case 'ArrowDown': return selected ? adjacentLaneEvent(events, selected, laneOrder, 1) : nextEvent(events, null, 1)
    case 'ArrowUp': return selected ? adjacentLaneEvent(events, selected, laneOrder, -1) : nextEvent(events, null, 1)
    case 'Escape': return 'close'
    default: return undefined
  }
}

const isUnavailable = (e: unknown) =>
  e instanceof StreamUnavailableError || (e instanceof Error && /^HTTP 503\b/.test(e.message))

/**
 * Fit with the reason when there is no range: `unavailable` when `/timeline/range` failed with 503 (the catalog could
 * not be read), so the caller can tell that from an empty recording or a 404.
 */
export async function fitRangeOutcome(source: StreamSource): Promise<{ view: View | null; unavailable: boolean }> {
  let range
  try {
    range = await streamTimelineApi.range(source)
  } catch (e) {
    return { view: null, unavailable: isUnavailable(e) }
  }
  const first = range.from ? Date.parse(range.from) : NaN
  const last = range.to ? Date.parse(range.to) : NaN
  if (!Number.isFinite(first) || !Number.isFinite(last)) return { view: null, unavailable: false }
  const room = Math.max(2000, (last - first) * 0.02)
  return { view: { t0: first - room, t1: last + room }, unavailable: false }
}

/** Fit across sources (the stacked timelines): the union of their recorded ranges. */
export async function fitRangeOutcomeAll(sources: StreamSource[]): Promise<{ view: View | null; unavailable: boolean }> {
  const outcomes = await Promise.all(sources.map(fitRangeOutcome))
  const views = outcomes.flatMap(o => (o.view ? [o.view] : []))
  return {
    view: views.length ? { t0: Math.min(...views.map(v => v.t0)), t1: Math.max(...views.map(v => v.t1)) } : null,
    unavailable: outcomes.some(o => o.unavailable),
  }
}

/**
 * Fit across `sources` and move the shared window onto the range, remembering the view Fit was asked from (resolved
 * now: a live window moves with the clock) for Back. Shared by the Fit button and a locked timeline's automatic Fit.
 * `stillWanted` is checked after the ranges answer (a caller unmounted meanwhile applies nothing).
 */
export async function applyFit(sources: StreamSource[], stillWanted: () => boolean = () => true): Promise<{ applied: boolean; unavailable: boolean }> {
  const { from, to } = resolveWindow(timeWindowStore.state, Date.now())
  const { view, unavailable } = await fitRangeOutcomeAll(sources)
  if (!stillWanted() || !view) return { applied: false, unavailable }
  pushView({ t0: from, t1: to })
  setWindow(view.t0, view.t1, URL_SPAN_BOUNDS)
  return { applied: true, unavailable }
}

/**
 * Fit: the whole recorded range of the source, with 2 % room either side (at least 2 s) (index.html 758-770).
 * Null when `/timeline/range` fails (404 for an unknown source, 503 while the catalog is unavailable) or the
 * source has no rows.
 */
export async function fitRange(source: StreamSource): Promise<View | null> {
  return (await fitRangeOutcome(source)).view
}

/** Density buckets of several lanes as one series: summed per `t` (counts and colour shares), sorted by `t`. */
export function mergeBuckets(lists: DensityBucket[][]): DensityBucket[] {
  if (lists.length === 1) return lists[0]
  const byT = new Map<number, DensityBucket>()
  for (const list of lists) {
    for (const b of list) {
      const cur = byT.get(b.t)
      if (!cur) {
        byT.set(b.t, { t: b.t, count: b.count, byColour: { ...b.byColour } })
        continue
      }
      cur.count += b.count
      for (const [c, n] of Object.entries(b.byColour)) cur.byColour[c] = (cur.byColour[c] ?? 0) + n
    }
  }
  return [...byT.values()].sort((a, b) => a.t - b.t)
}

/** Trace fetches are keyed by a slot of this width, so stepping within an entity reuses the fetch. */
export const TRACE_RADIUS_MS = 7 * 24 * 3_600_000

/** The trace slot for an event time and the range fetched for it: the slot plus two radii either side. */
export function traceWindow(t: number): { slot: number; from: number; to: number } {
  const slot = Math.floor(t / TRACE_RADIUS_MS)
  return { slot, from: (slot - 2) * TRACE_RADIUS_MS, to: (slot + 3) * TRACE_RADIUS_MS }
}

/** Events per trace request (the events endpoint's limit). */
export const TRACE_LIMIT = 2000
const MIN_TRACE_RADIUS_MS = 1000

/** The window of a busy entity's trace: slots of width `radius`, the one holding `t` plus one either side, so `t` is centred. */
export function centredTraceWindow(t: number, radius: number): { slot: number; from: number; to: number } {
  const slot = Math.floor(t / radius)
  return { slot, from: (slot - 1) * radius, to: (slot + 2) * radius }
}

/**
 * The radius for a busy entity, from a truncated ascending page that started at `from`: about 60 % of
 * the limit in a centred window at the rate the page showed. A power of two seconds (stable cache keys),
 * at least 1 s, and always below `previous` so that each retry narrows.
 */
export function busyTraceRadius(page: StreamEvent[], from: number, previous: number): number {
  const last = page.length ? eventTime(page[page.length - 1]) : from
  const perMs = Math.max(1, page.length) / Math.max(1, last - from)
  const wanted = (TRACE_LIMIT * 0.6) / 3 / perMs
  let r = MIN_TRACE_RADIUS_MS
  while (r * 2 <= wanted) r *= 2
  while (r >= previous && r > MIN_TRACE_RADIUS_MS) r /= 2
  return r
}

export interface TraceFetch { events: StreamEvent[]; truncated: boolean; radius: number | null; slot: number }

/**
 * The events of an entity's trace around `t`. The first request covers `traceWindow(t)` (or, for an entity
 * already known to be busy, `centredTraceWindow(t, knownRadius)`). While a page comes back truncated, a
 * narrower window centred on `t` is fetched instead (at most twice more), so the selected event is in
 * the trace; `truncated` says the last window still had more.
 */
export async function fetchTrace(fetchPage: (from: number, to: number) => Promise<{ events: StreamEvent[]; hasMore: boolean }>,
  t: number, knownRadius: number | null): Promise<TraceFetch> {
  let radius = knownRadius
  let w = radius === null ? traceWindow(t) : centredTraceWindow(t, radius)
  for (let attempt = 0; ; attempt++) {
    const page = await fetchPage(w.from, w.to)
    if (!page.hasMore || attempt === 2 || radius === MIN_TRACE_RADIUS_MS) {
      return { events: page.events, truncated: page.hasMore, radius, slot: w.slot }
    }
    radius = busyTraceRadius(page.events, w.from, radius ?? TRACE_RADIUS_MS)
    w = centredTraceWindow(t, radius)
  }
}

/**
 * A selected event that is not among the loaded events (density mode, a shared link, back navigation):
 * its record through the replay endpoint gives its time, then the 1 ms around it gives it in the
 * stream's shape (lane, colour, entity). Null when either is missing.
 */
export async function fetchSelectedEvent(q: StreamQueryParams, ref: SelectedRef, signal?: AbortSignal): Promise<StreamEvent | null> {
  const page = await cassettesApi.getTopicRecords(ref.topic, {
    partition: ref.partition, offset_from: ref.offset, offset_to: ref.offset, limit: 1,
  }, signal)
  const rec = page.data.find(r => r.partition === ref.partition && r.offset === ref.offset)
  if (!rec) return null
  const t = Date.parse(rec.timestamp)
  if (!Number.isFinite(t)) return null
  const res = await streamTimelineApi.events(q, t, t + 1, { limit: 2000 }, signal)
  const key = eventKey(ref)
  return res.events.find(e => eventKey(e) === key) ?? null
}

/**
 * Do two lane lists draw the same? Buckets by identity (they come from a memoised merge), events element
 * by element (each render filters them per lane into a new array). Lets the caller keep the previous
 * array, because StreamCanvas redraws its base layer whenever `lanes` changes identity.
 */
export function sameCanvasLanes(a: CanvasLane[], b: CanvasLane[]): boolean {
  if (a === b) return true
  if (a.length !== b.length) return false
  for (let i = 0; i < a.length; i++) {
    const x = a[i]
    const y = b[i]
    if (x.key !== y.key || x.label !== y.label || x.colour !== y.colour || x.mode !== y.mode || x.message !== y.message
      || x.messageTone !== y.messageTone || x.buckets !== y.buckets || x.events.length !== y.events.length) return false
    for (let j = 0; j < x.events.length; j++) if (x.events[j] !== y.events[j]) return false
  }
  return true
}
