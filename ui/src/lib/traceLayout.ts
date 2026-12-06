import type { SpanNode, TraceView } from '../api/telemetry'

export interface WaterfallRow {
  span: SpanNode
  depth: number
  leftPct: number
  widthPct: number
}

const MIN_WIDTH_PCT = 0.2

/** Depth-first rows with bar offsets and widths as a percentage of the trace duration. */
export function flattenTrace(view: TraceView): WaterfallRow[] {
  const total = Math.max(1, view.durationNanos)
  const rows: WaterfallRow[] = []
  const visit = (span: SpanNode, depth: number) => {
    // clamp: a child may end after the computed trace end, and the minimum width can push a
    // far-right bar past the track
    const leftPct = Math.min(100, Math.max(0, (span.startOffsetNanos / total) * 100))
    const widthPct = Math.min(Math.max(MIN_WIDTH_PCT, (span.durationNanos / total) * 100), Math.max(0, 100 - leftPct))
    rows.push({ span, depth, leftPct, widthPct })
    span.children.forEach(c => visit(c, depth + 1))
  }
  view.roots.forEach(r => visit(r, 0))
  return rows
}

export function formatDuration(nanos: number): string {
  if (nanos < 1_000) return `${nanos} ns`
  if (nanos < 1_000_000) return `${(nanos / 1_000).toFixed(1)} µs`
  if (nanos < 1_000_000_000) return `${(nanos / 1_000_000).toFixed(2)} ms`
  return `${(nanos / 1_000_000_000).toFixed(2)} s`
}
