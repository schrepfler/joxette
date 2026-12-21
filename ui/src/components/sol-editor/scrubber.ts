// Pure model behind the session scrubber: warp bands between recorded and replayed time,
// the merged schedule of every session, and the dry-run log around a playhead.
import type { SolRecordedEvent, SolSequenceExample, SolSegment } from '../../api/client'
import { SOL_NEUTRAL, type SolTagColor } from '../sol-colors'
import { compactDuration } from '../stream/streamDraw'

/** One segment on both tracks; all edges in ms from the session's start (see `warpBands`). */
export interface WarpBand {
  /** The segment's index in `ex.segments`; null for the Session band of an unmatched example. */
  segment: number | null
  label: string
  colour: SolTagColor
  rec0: number
  rec1: number
  rep0: number
  rep1: number
}

/**
 * One band per segment. Replayed edges are laid end to end (`replayedMs`). Recorded edges come from the
 * recorded timestamps, from the first record's ts: every segment starts at the record just before its first
 * sourced event (0 when that event is the first record) and ends at its last sourced record, so a band covers
 * the time that led up to its events. An empty segment (no events) is a zero-width band at the previous edge.
 * A start with no record to read (only synthetic events, a record past the cap) falls back to the previous
 * edge; an end with none (also a segment cut by the cap) to the band's own start (`rec0`) plus `originalMs`. Edges never decrease and stay within
 * [0, originalTotalMs]; bare track is time no kept event covers (removed records, a dropped prefix).
 */
export function warpBands(ex: SolSequenceExample, tagColors: Record<string, SolTagColor>): WarpBand[] {
  const recTotal = Math.max(ex.originalTotalMs, 0)
  if (ex.segments.length === 0) {
    return [{
      segment: null, label: 'Session', colour: SOL_NEUTRAL,
      rec0: 0, rec1: recTotal, rep0: 0, rep1: ex.replayedTotalMs,
    }]
  }
  const origin = ex.recorded.length > 0 ? Date.parse(ex.recorded[0].ts) : NaN
  const recordAt = (j: number): number | undefined => {
    const r = ex.recorded[j]
    const ms = r ? Date.parse(r.ts) - origin : NaN
    return Number.isFinite(ms) ? ms : undefined
  }
  const sourceOf = (i: number): number | undefined => {
    const j = ex.sources[i]
    return j === null || j === undefined || j >= ex.recorded.length ? undefined : j
  }
  const clamp = (ms: number, lo: number) => Math.min(Math.max(ms, lo, 0), recTotal)

  const bands: WarpBand[] = []
  let prev = 0
  let rep = 0
  ex.segments.forEach((seg, i) => {
    const last = Math.min(seg.to, ex.events.length)
    let rec0 = prev
    let rec1 = prev
    // An empty segment reads no source: `sources[seg.from]` belongs to the next segment.
    if (seg.to > seg.from) {
      let first: number | undefined
      for (let k = seg.from; k < last && first === undefined; k++) first = sourceOf(k)
      const start = first === undefined ? undefined : first > 0 ? recordAt(first - 1) : 0
      // A segment cut by the cap ends past the shown events: its last record is unknown.
      const cut = seg.count > seg.to - seg.from
      let end: number | undefined
      if (!cut) {
        for (let k = last - 1; k >= seg.from && end === undefined; k--) {
          const j = sourceOf(k)
          if (j !== undefined) end = recordAt(j)
        }
      }
      rec0 = clamp(start ?? prev, prev)
      rec1 = clamp(end ?? rec0 + seg.originalMs, rec0)
    }
    bands.push({
      segment: i, label: bandLabel(seg), colour: bandColour(seg, tagColors),
      rec0, rec1, rep0: rep, rep1: rep + seg.replayedMs,
    })
    prev = rec1
    rep += seg.replayedMs
  })
  return bands
}

function bandLabel(seg: SolSegment): string {
  switch (seg.kind) {
    case 'prefix': return 'Prefix'
    case 'suffix': return 'Suffix'
    case 'tag': return seg.label ?? '⋯'
    case 'gap': return '⋯'
  }
}

function bandColour(seg: SolSegment, tagColors: Record<string, SolTagColor>): SolTagColor {
  return seg.kind === 'tag' && seg.label ? tagColors[seg.label] ?? SOL_NEUTRAL : SOL_NEUTRAL
}

/**
 * Maps a replayed playhead to a recorded position. Inside a band it is linear; at a shared
 * edge a zero-width (cut) band wins and resolves to its recorded end, else the later band wins.
 */
export function recordedAt(bands: WarpBand[], replayedMs: number): number {
  if (bands.length === 0) return 0
  const total = bands[bands.length - 1].rep1
  const t = Math.min(Math.max(replayedMs, 0), total)
  let hit: WarpBand | null = null
  let cut: WarpBand | null = null
  for (const b of bands) {
    if (t >= b.rep0 && t <= b.rep1) {
      if (b.rep1 <= b.rep0) cut = b
      else hit = b
    }
  }
  // Recorded edges may leave unbanded time between bands, so a cut band at the playhead wins over its
  // neighbours: its recorded end lies between theirs, which keeps the mapping monotonic.
  if (cut) return cut.rec1
  if (!hit) return bands[bands.length - 1].rec1
  return hit.rec0 + ((t - hit.rep0) / (hit.rep1 - hit.rep0)) * (hit.rec1 - hit.rec0)
}

export interface ScheduledEvent {
  entityId: string
  index: number
  atMs: number
  event: string
  /** The recorded record this event replays; null for a synthetic event or one past the cap. */
  source: SolRecordedEvent | null
  /** Whether the event is sent by the replay: its `sources` entry is non-null, even past the cap. */
  sent: boolean
}

function sourceOf(ex: SolSequenceExample, i: number): SolRecordedEvent | null {
  const s = ex.sources[i]
  return s === null || s === undefined ? null : (ex.recorded[s] ?? null)
}

/** Every event of one session at its schedule offset, synthetic events included. */
export function sessionSchedule(ex: SolSequenceExample): ScheduledEvent[] {
  return ex.events.map((event, i) => ({
    entityId: ex.entityId, index: i, atMs: ex.offsetsMs[i] ?? 0, event,
    source: sourceOf(ex, i), sent: ex.sources[i] != null,
  }))
}

/**
 * The sessions' sent events on one timeline: each session shifted by how long after the
 * earliest session it started (recorded time over speed), synthetic events dropped.
 * A speed that is not a positive finite number counts as 1.
 */
export function mergedSchedule(examples: SolSequenceExample[], speed: number): ScheduledEvent[] {
  const pace = Number.isFinite(speed) && speed > 0 ? speed : 1
  const firstTs = (ex: SolSequenceExample) => Date.parse(ex.recorded[0].ts)
  const live = examples.filter((ex) =>
    ex.recorded.length > 0 && ex.sources.some((s) => s != null) && !Number.isNaN(firstTs(ex)))
  if (live.length === 0) return []
  const earliest = Math.min(...live.map(firstTs))
  const merged: ScheduledEvent[] = []
  for (const ex of live) {
    const shift = (firstTs(ex) - earliest) / pace
    for (const ev of sessionSchedule(ex)) {
      if (!ev.sent) continue
      merged.push({ ...ev, atMs: ev.atMs + shift })
    }
  }
  return merged.sort((a, b) =>
    a.atMs - b.atMs || cmp(a.entityId, b.entityId) || a.index - b.index)
}

function cmp(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

export interface LogRow {
  entityId: string
  atMs: number
  event: string
  where: string
  status: 'sent' | 'next' | 'not-sent'
  note: string
}

export const NOTHING_TO_PLAY = 'Nothing to play: the replay takes 0s'

function rowFor(ev: ScheduledEvent, status: LogRow['status'], note: string): LogRow {
  const src = ev.source
  return {
    entityId: ev.entityId,
    atMs: ev.atMs,
    event: ev.event,
    where: src ? `${src.topic} p${src.partition} #${src.offset} → ${src.topic}` : '',
    status,
    note,
  }
}

/**
 * The last `before` events up to the playhead, then the first event after it. A sent event
 * whose record is past the cap shows as sent with no position; a synthetic event as not sent.
 */
export function dryRunLog(schedule: ScheduledEvent[], playheadMs: number, before = 3): LogRow[] {
  const sorted = [...schedule].sort((a, b) => a.atMs - b.atMs)
  const due = sorted.filter((ev) => ev.atMs <= playheadMs)
  const past = before > 0 ? due.slice(-before) : []
  const rows = past.map((ev) => {
    if (!ev.sent) return rowFor(ev, 'not-sent', 'synthetic — not sent')
    return ev.source ? rowFor(ev, 'sent', '') : rowFor(ev, 'sent', 'beyond the shown events')
  })
  const next = sorted.find((ev) => ev.atMs > playheadMs)
  if (next) rows.push(rowFor(next, 'next', `in ${compactDuration(next.atMs - playheadMs)}`))
  return rows
}
