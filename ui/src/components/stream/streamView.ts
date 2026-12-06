// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: pure helpers for client-side dim chips, JSON-path chips, keyboard steps and Fit from cassette summaries.
import { cassettesApi, type CassetteSummary } from '../../api/client'
import {
  NONE_LANE, streamTimelineApi, StreamUnavailableError,
  type DensityBucket, type FilterChip, type LaneDimension, type StreamEvent, type StreamQueryParams, type StreamSource,
} from '../../api/streamTimeline'
import type { DatasetSummarySelection } from '../DatasetSummaryPanel'
import type { CanvasLane } from './StreamCanvas'
import { adjacentLaneEvent, eventKey, nextEvent, type View } from './streamLayout'
import { parseDimension, type SelectedRef } from './streamUrlState'

function jsonValue(preview: string | null, path: string): string | null | undefined {
  if (!preview) return undefined
  let node: unknown
  try {
    node = JSON.parse(preview)
  } catch {
    return undefined                     // a truncated or non-JSON preview cannot answer
  }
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
  if (chip.key.startsWith('json:')) {
    const v = jsonValue(e.preview, chip.key.slice(5))
    return v === undefined ? null : norm(v) === chip.value
  }
  return null
}

/** Dim chips highlight: an event is dimmed when it misses any dim chip it can be judged on. */
export function isDimmedBy(dims: FilterChip[], lanesBy: LaneDimension, colourBy: LaneDimension | null): (e: StreamEvent) => boolean {
  const active = dims.filter(c => c.mode === 'dim')
  if (active.length === 0) return () => false
  return e => active.some(c => chipMatches(e, c, lanesBy, colourBy) === false)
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
 * Fit with the reason when there is no range: `unavailable` when a summary failed with 503
 * (the catalog could not be read), so the caller can tell that from an empty recording.
 */
export async function fitRangeOutcome(source: StreamSource): Promise<{ view: View | null; unavailable: boolean }> {
  const settled = await Promise.allSettled<CassetteSummary>(source.kind === 'topics'
    ? source.topics.map(t => cassettesApi.getTopicSummary(t))
    : [cassettesApi.getEntitySummary(source.type, source.id)])
  const summaries = settled.flatMap(s => (s.status === 'fulfilled' && s.value ? [s.value] : []))
  const unavailable = settled.some(s => s.status === 'rejected' && isUnavailable(s.reason))
  const froms = summaries.map(s => (s.from ? Date.parse(s.from) : NaN)).filter(Number.isFinite)
  const tos = summaries.map(s => (s.to ? Date.parse(s.to) : NaN)).filter(Number.isFinite)
  if (froms.length === 0 || tos.length === 0) return { view: null, unavailable }
  const first = Math.min(...froms)
  const last = Math.max(...tos)
  const room = Math.max(2000, (last - first) * 0.02)
  return { view: { t0: first - room, t1: last + room }, unavailable }
}

/**
 * Fit: the whole recorded range of the source, with 2 % room either side (index.html 758-770).
 * A summary that fails (404 for a topic or entity with no recording, 503 while the catalog is
 * unavailable) is skipped; null when none answers with a range.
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

/**
 * A selected event that is not among the loaded events (density mode, a shared link, back navigation):
 * its record through the replay endpoint gives its time, then the 1 ms around it gives it in the
 * stream's shape (lane, colour, entity). Null when either is missing.
 */
export async function fetchSelectedEvent(q: StreamQueryParams, ref: SelectedRef): Promise<StreamEvent | null> {
  const page = await cassettesApi.getTopicRecords(ref.topic, {
    partition: ref.partition, offset_from: ref.offset, offset_to: ref.offset, limit: 1,
  })
  const rec = page.data.find(r => r.partition === ref.partition && r.offset === ref.offset)
  if (!rec) return null
  const t = Date.parse(rec.timestamp)
  if (!Number.isFinite(t)) return null
  const res = await streamTimelineApi.events(q, t, t + 1, { limit: 2000 })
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
