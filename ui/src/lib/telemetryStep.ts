import { seriesId, type SeriesBucket, type SeriesSpec } from '../api/telemetry'

export const STEP_LADDER_SECONDS = [10, 30, 60, 300, 900, 3600, 21_600, 86_400] as const
/** Points per chunk; well under the server's 2000-point cap. */
export const CHUNK_POINTS = 500
/** Metrics retention: nothing older is ever requested. */
export const RETENTION_SECONDS = 90 * 86_400
const EDGE_MARGIN = 0.25

/** About one point per 2 px, rounded up to the ladder. */
export function chooseStep(spanSeconds: number, widthPx: number): number {
  const points = Math.max(1, Math.floor(widthPx / 2))
  const raw = spanSeconds / points
  for (const s of STEP_LADDER_SECONDS) if (s >= raw) return s
  return STEP_LADDER_SECONDS[STEP_LADDER_SECONDS.length - 1]
}

export function formatStep(seconds: number): string {
  if (seconds < 60) return `${seconds}s`
  if (seconds < 3600) return `${seconds / 60}m`
  if (seconds < 86_400) return `${seconds / 3600}h`
  return `${seconds / 86_400}d`
}

/**
 * How long after a chunk's end its last buckets may still be missing: export, Collector batching
 * and the lake commit all lag real time. A chunk is trusted as complete only after this.
 */
export function settleSeconds(step: number): number {
  return Math.max(2 * step, 90)
}

export function chunkSpanSeconds(step: number): number {
  return step * CHUNK_POINTS
}

export function chunkStartFor(tSec: number, step: number): number {
  const span = chunkSpanSeconds(step)
  return Math.floor(tSec / span) * span
}

/** End of a chunk request; the chunk holding now stops at the bucket after now (no future gaps). */
export function chunkEndFor(chunkStart: number, step: number, nowSec: number): number {
  const end = chunkStart + chunkSpanSeconds(step)
  const liveEnd = (Math.floor(nowSec / step) + 1) * step
  return Math.min(end, Math.max(liveEnd, chunkStart + step))
}

/**
 * Chunk starts covering the visible range, plus the neighbour chunk on a side whose loaded
 * edge is within a quarter chunk of the view. Never in the future, never past retention.
 */
export function chunksFor(visibleFrom: number, visibleTo: number, step: number, nowSec: number): number[] {
  const span = chunkSpanSeconds(step)
  const margin = span * EDGE_MARGIN
  const oldest = chunkStartFor(nowSec - RETENTION_SECONDS, step)
  const newest = chunkStartFor(nowSec, step)
  let first = chunkStartFor(visibleFrom, step)
  let last = chunkStartFor(visibleTo, step)
  if (visibleFrom - first < margin) first -= span
  if (last + span - visibleTo < margin) last += span
  first = Math.max(first, oldest)
  last = Math.min(last, newest)
  const out: number[] = []
  for (let c = first; c <= last; c += span) out.push(c)
  return out
}

/** First second a chunk request may start at: never before now - retention. */
export function chunkRequestStart(chunkStart: number, nowSec: number): number {
  return Math.max(chunkStart, nowSec - RETENTION_SECONDS)
}

export function seriesChunkKey(spec: SeriesSpec, step: number, chunkStart: number) {
  return ['telemetry', 'series', seriesId(spec), step, chunkStart] as const
}

export function toSeconds(iso: string): number {
  return Math.floor(Date.parse(iso) / 1000)
}

/**
 * Concatenates chunks, de-duplicated by bucket time (later wins), ascending. Callers pass
 * oldest data first and live/pushed data last, so fresher values override older ones.
 */
export function mergeBuckets(chunks: SeriesBucket[][]): SeriesBucket[] {
  const byTime = new Map<number, SeriesBucket>()
  for (const chunk of chunks) for (const b of chunk) byTime.set(toSeconds(b.t), b)
  return [...byTime.entries()].sort((a, b) => a[0] - b[0]).map(([, b]) => b)
}

export function gapBucketAt(sec: number): SeriesBucket {
  return { t: new Date(sec * 1000).toISOString(), value: null, min: null, max: null }
}

/**
 * Fills every missing slot between the first and the last bucket with a null (gap) bucket, so the
 * series is a regular grid and a logical bar index maps to time as first + index x step.
 * Input must be ascending and de-duplicated (see mergeBuckets).
 */
export function densifyBuckets(buckets: SeriesBucket[], step: number): SeriesBucket[] {
  if (buckets.length < 2) return buckets
  const bySec = new Map(buckets.map(b => [toSeconds(b.t), b]))
  const first = toSeconds(buckets[0].t)
  const last = toSeconds(buckets[buckets.length - 1].t)
  const out: SeriesBucket[] = []
  for (let t = first; t <= last; t += step) out.push(bySec.get(t) ?? gapBucketAt(t))
  return out
}

/** Drops side-map entries whose time the loaded chunks already contain; the pushed tail beyond them stays. */
export function pruneExtras(extras: Map<number, SeriesBucket>, loaded: SeriesBucket[]): void {
  const have = new Set(loaded.map(b => toSeconds(b.t)))
  for (const t of [...extras.keys()]) if (have.has(t)) extras.delete(t)
}

/** Time range (epoch s) to logical bar range of a grid that starts at t0 with the given step. */
export function timeToLogical(r: { from: number; to: number }, t0: number, gridStep: number) {
  return { from: (r.from - t0) / gridStep, to: (r.to - t0) / gridStep }
}

export function logicalToTime(lr: { from: number; to: number }, t0: number, gridStep: number) {
  return { from: t0 + lr.from * gridStep, to: t0 + lr.to * gridStep }
}
