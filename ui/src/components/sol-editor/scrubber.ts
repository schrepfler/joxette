// Pure model behind the session scrubber: warp bands between recorded and replayed time,
// the merged schedule of every session, and the dry-run log around a playhead.
import type { SolRecordedEvent, SolSequenceExample, SolSegment } from '../../api/client'
import { SOL_NEUTRAL, type SolTagColor } from '../sol-colors'
import { compactDuration } from '../stream/streamDraw'

/** One segment laid end to end on both tracks; all edges in ms from the session's start. */
export interface WarpBand {
  /** The pattern element of the segment; null for prefix, suffix and an unmatched session. */
  segment: number | null
  label: string
  colour: SolTagColor
  rec0: number
  rec1: number
  rep0: number
  rep1: number
}

export function warpBands(ex: SolSequenceExample, tagColors: Record<string, SolTagColor>): WarpBand[] {
  if (ex.segments.length === 0) {
    return [{
      segment: null, label: 'Session', colour: SOL_NEUTRAL,
      rec0: 0, rec1: ex.originalTotalMs, rep0: 0, rep1: ex.replayedTotalMs,
    }]
  }
  const bands: WarpBand[] = []
  let rec = 0
  let rep = 0
  for (const seg of ex.segments) {
    bands.push({
      segment: seg.element, label: bandLabel(seg), colour: bandColour(seg, tagColors),
      rec0: rec, rec1: rec + seg.originalMs, rep0: rep, rep1: rep + seg.replayedMs,
    })
    rec += seg.originalMs
    rep += seg.replayedMs
  }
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
 * edge the later band wins, so a zero-width (cut) band resolves to its recorded end.
 */
export function recordedAt(bands: WarpBand[], replayedMs: number): number {
  if (bands.length === 0) return 0
  const total = bands[bands.length - 1].rep1
  const t = Math.min(Math.max(replayedMs, 0), total)
  let hit: WarpBand | null = null
  for (const b of bands) {
    if (t >= b.rep0 && t <= b.rep1) hit = b
  }
  if (!hit) return bands[bands.length - 1].rec1
  if (hit.rep1 <= hit.rep0) return hit.rec1
  return hit.rec0 + ((t - hit.rep0) / (hit.rep1 - hit.rep0)) * (hit.rec1 - hit.rec0)
}

export interface ScheduledEvent {
  entityId: string
  index: number
  atMs: number
  event: string
  /** The recorded record this event replays; null for a synthetic event or one past the cap. */
  source: SolRecordedEvent | null
}

function sourceOf(ex: SolSequenceExample, i: number): SolRecordedEvent | null {
  const s = ex.sources[i]
  return s === null || s === undefined ? null : (ex.recorded[s] ?? null)
}

/** Every event of one session at its schedule offset, synthetic events included. */
export function sessionSchedule(ex: SolSequenceExample): ScheduledEvent[] {
  return ex.events.map((event, i) => ({
    entityId: ex.entityId, index: i, atMs: ex.offsetsMs[i] ?? 0, event, source: sourceOf(ex, i),
  }))
}

/**
 * The sessions' sourced events on one timeline: each session shifted by how long after the
 * earliest session it started (recorded time over speed), synthetic events dropped.
 */
export function mergedSchedule(examples: SolSequenceExample[], speed: number): ScheduledEvent[] {
  const live = examples.filter((ex) => ex.recorded.length > 0 && ex.sources.some((s) => s !== null))
  if (live.length === 0) return []
  const firstTs = (ex: SolSequenceExample) => Date.parse(ex.recorded[0].ts)
  const earliest = Math.min(...live.map(firstTs))
  const merged: ScheduledEvent[] = []
  for (const ex of live) {
    const shift = (firstTs(ex) - earliest) / speed
    for (const ev of sessionSchedule(ex)) {
      if (ev.source === null) continue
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
    atMs: ev.atMs,
    event: ev.event,
    where: src ? `${src.topic} p${src.partition} #${src.offset} → ${src.topic}` : '',
    status,
    note,
  }
}

/**
 * The last `before` events up to the playhead, then the first event after it. Synthetic
 * events (no source) show as not sent.
 */
export function dryRunLog(schedule: ScheduledEvent[], playheadMs: number, before = 3): LogRow[] {
  const sorted = [...schedule].sort((a, b) => a.atMs - b.atMs)
  const past = sorted.filter((ev) => ev.atMs <= playheadMs).slice(-before)
  const rows = past.map((ev) => (ev.source === null
    ? rowFor(ev, 'not-sent', 'synthetic — not sent')
    : rowFor(ev, 'sent', '')))
  const next = sorted.find((ev) => ev.atMs > playheadMs)
  if (next) rows.push(rowFor(next, 'next', `in ${compactDuration(next.atMs - playheadMs)}`))
  return rows
}
