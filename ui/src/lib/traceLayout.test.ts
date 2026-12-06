import { describe, it, expect } from 'vitest'
import { flattenTrace, formatDuration } from './traceLayout'
import type { SpanNode, TraceView } from '../api/telemetry'

const span = (id: string, offset: number, duration: number, children: SpanNode[] = []): SpanNode => ({
  spanId: id, parentSpanId: null, name: id, instanceId: 'h:1', kind: 'INTERNAL', status: 'OK', statusMessage: null,
  startTime: '2026-12-05T10:00:00Z', startOffsetNanos: offset, durationNanos: duration, attributes: {}, events: [], children,
})

describe('flattenTrace', () => {
  it('lists spans depth-first with offsets and widths as a share of the trace', () => {
    const view: TraceView = {
      traceId: 't', startTime: '2026-12-05T10:00:00Z', durationNanos: 10_000_000, spanCount: 3, truncated: false,
      roots: [span('batch', 0, 10_000_000, [span('route', 1_000_000, 2_000_000), span('write', 6_000_000, 3_000_000)])],
    }

    const rows = flattenTrace(view)

    expect(rows.map(r => [r.span.name, r.depth])).toEqual([['batch', 0], ['route', 1], ['write', 1]])
    expect(rows[2].leftPct).toBeCloseTo(60)
    expect(rows[2].widthPct).toBeCloseTo(30)
  })

  it('gives zero-length spans a visible minimum width', () => {
    const view: TraceView = { traceId: 't', startTime: '', durationNanos: 1000, spanCount: 1, truncated: false, roots: [span('x', 0, 0)] }
    expect(flattenTrace(view)[0].widthPct).toBeGreaterThan(0)
  })

  it.each([
    ['a zero-length span at the far right', span('x', 1000, 0)],
    ['a child that ends after the trace', span('x', 900, 400)],
  ])('keeps %s inside the track', (_label, s) => {
    const view: TraceView = { traceId: 't', startTime: '', durationNanos: 1000, spanCount: 1, truncated: false, roots: [s] }
    const row = flattenTrace(view)[0]
    expect(row.leftPct).toBeLessThanOrEqual(100)
    expect(row.leftPct + row.widthPct).toBeLessThanOrEqual(100)
  })
})

describe('formatDuration', () => {
  it.each([[850, '850 ns'], [12_300, '12.3 µs'], [4_560_000, '4.56 ms'], [2_500_000_000, '2.50 s']])(
    '%i ns → %s', (nanos, label) => expect(formatDuration(nanos)).toBe(label))
})
