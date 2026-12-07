import { describe, expect, it, vi } from 'vitest'
import type { StreamEvent } from '../../api/streamTimeline'
import {
  adjacentLaneEvent, buildTrace, capLanes, chooseStreamStep, chunkEndFor, chunkStartFor, chunkWidthMs, compareEvents,
  eventKey, eventMicros, eventsInRange, eventTime, laneHeight, laneMode, mergeEvents, minimalManualOrder, moveLane, nearestEvent, nextEvent, niceCeil,
  mergeSortedEvents, orderLanes, panView, stableLaneOrder, SortedLiveEvents, streamChunks, timeAt, wantsEvents, wheelFactor, xAt, zoomView, EVENT_MODE_MAX, STEP_LADDER_S, type LiveEntry,
} from './streamLayout'

const T0 = Date.UTC(2026, 11, 6, 10)
const ev = (lane: string, ms: number, offset: number, topic = 'orders', entity: string | null = null): StreamEvent => ({
  topic, partition: 0, offset, timestamp: new Date(T0 + ms).toISOString(), recordedAt: new Date(T0 + ms + 5).toISOString(),
  key: `k${offset}`, messageType: null, lane, colour: null, entity: entity ? { type: 'order', id: entity } : null, preview: '{}',
})

describe('time ↔ x and navigation', () => {
  const v = { t0: T0, t1: T0 + 1000 }
  it('maps time to x and back', () => {
    expect(xAt(T0 + 250, v, 1000)).toBe(250)
    expect(timeAt(500, v, 1000)).toBe(T0 + 500)
  })
  it('zooms around the anchor and respects the limits', () => {
    const z = zoomView(v, 0.5, 250, 1000, { minMs: 100, maxMs: 10_000 })
    expect(z.t1 - z.t0).toBe(500)
    expect(timeAt(250, z, 1000)).toBeCloseTo(T0 + 250)
    expect(zoomView(v, 0.001, 0, 1000, { minMs: 100, maxMs: 10_000 }).t1 - T0).toBe(100)
    expect(zoomView(v, 1000, 0, 1000, { minMs: 100, maxMs: 10_000 }).t1 - T0).toBe(10_000)
  })
  it('pans by pixels', () => {
    expect(panView(v, 100, 1000)).toEqual({ t0: T0 + 100, t1: T0 + 1100 })
  })
  it.each([[100, 1000, 44], [400, 3, 76], [2000, 3, 76], [100, 40, 44], [300, 40, 26]])(
    'lane height for %ipx and %i lanes', (h, n, expected) => {
      expect(laneHeight(h, n, h === 300)).toBe(expected)
    })
})

describe('steps and chunks', () => {
  it.each([
    [60_000, 1000, 1],         // 1 min over 250 bins → 0.24 s → 1 s
    [3_600_000, 1000, 15],     // 1 h → 14.4 s → 15 s
    [86_400_000, 1200, 300],   // 1 d over 300 bins → 288 s → 300 s
    [400 * 86_400_000, 1000, 86_400],
  ])('chooses step for span %i over %ipx', (span, width, step) => {
    expect(chooseStreamStep(span, width)).toBe(step)
    expect(STEP_LADDER_S).toContain(step)
  })
  it('aligns chunks to the epoch and never asks the future', () => {
    const step = 60
    const w = chunkWidthMs(step)
    expect(w).toBe(30_000_000)
    expect(chunkStartFor(w * 3 + 5, step)).toBe(w * 3)
    const now = w * 10 + 1_000_000
    expect(chunkEndFor(w * 10, step, now)).toBe(w * 10 + 1_020_000)   // the bucket after now
    expect(chunkEndFor(w * 9, step, now)).toBe(w * 10)
    const chunks = streamChunks(w * 9 + w / 2, now, step, now)
    expect(chunks).toEqual([w * 9, w * 10])
    expect(streamChunks(now + w, now + 2 * w, step, now)).toEqual([])
  })
  it('adds the neighbour chunk near an edge', () => {
    const step = 60
    const w = chunkWidthMs(step)
    expect(streamChunks(w * 5 + w * 0.1, w * 5 + w * 0.5, step, w * 100)).toEqual([w * 4, w * 5])
    expect(streamChunks(w * 5 + w * 0.5, w * 5 + w * 0.9, step, w * 100)).toEqual([w * 5, w * 6])
  })
})

describe('lanes', () => {
  const totals = [{ lane: 'b', total: 5 }, { lane: 'a', total: 9 }, { lane: 'c', total: 5 }, { lane: 'd', total: 1 }]
  it('orders pinned, then manual order, then count, then name, and drops hidden', () => {
    expect(orderLanes(totals, { pinned: [], hidden: [], order: [] })).toEqual(['a', 'b', 'c', 'd'])
    expect(orderLanes(totals, { pinned: ['d', 'ghost'], hidden: ['a'], order: ['c'] })).toEqual(['d', 'ghost', 'c', 'b'])
  })
  it.each([
    ['starts by count, then name', [], [['a', 1], ['b', 5], ['c', 5]], ['b', 'c', 'a']],
    ['keeps the order of lanes still present, whatever their counts now', ['a', 'b', 'c'], [['a', 1], ['b', 9], ['c', 50]], ['a', 'b', 'c']],
    ['appends new lanes by count', ['b', 'a'], [['a', 1], ['b', 2], ['x', 3], ['y', 7]], ['b', 'a', 'y', 'x']],
    ['drops lanes that disappeared', ['a', 'b', 'c'], [['c', 1], ['a', 2]], ['a', 'c']],
    ['empty data drops everything', ['a', 'b'], [], []],
  ] as [string, string[], [string, number][], string[]][])('stable automatic order: %s', (_, prev, totals, expected) => {
    expect(stableLaneOrder(prev, totals.map(([lane, total]) => ({ lane, total })))).toEqual(expected)
  })
  it('a stable automatic order is idempotent', () => {
    const totals = [{ lane: 'p0', total: 3 }, { lane: 'p1', total: 9 }, { lane: 'p2', total: 1 }]
    const once = stableLaneOrder(['p2'], totals)
    expect(stableLaneOrder(once, totals)).toEqual(once)
  })
  it('pins and the manual order win over the automatic order', () => {
    const totals = [{ lane: 'a', total: 1 }, { lane: 'b', total: 2 }, { lane: 'c', total: 3 }, { lane: 'd', total: 4 }]
    expect(orderLanes(totals, { pinned: [], hidden: [], order: [] }, ['a', 'b', 'c', 'd'])).toEqual(['a', 'b', 'c', 'd'])
    expect(orderLanes(totals, { pinned: ['c'], hidden: ['b'], order: ['d'] }, ['a', 'b', 'c', 'd'])).toEqual(['c', 'd', 'a'])
  })
  it('caps at 50 and collapses the rest', () => {
    const many = Array.from({ length: 53 }, (_, i) => `l${i}`)
    const { visible, overflow } = capLanes(many)
    expect(visible).toHaveLength(50)
    expect(overflow).toEqual(['l50', 'l51', 'l52'])
  })
  it('moves a lane before another or to the end', () => {
    expect(moveLane(['a', 'b', 'c'], 'c', 'a')).toEqual(['c', 'a', 'b'])
    expect(moveLane(['a', 'b', 'c'], 'a', null)).toEqual(['b', 'c', 'a'])
  })
})

describe('density vs events', () => {
  it.each([
    [2000, false, false, true],
    [2001, false, false, false],
    [1700, false, true, false],   // live, coming from density: needs ≤ 1600
    [1700, true, true, true],     // live, already events: stays until 2000
  ])('%i visible, wasEvents=%s, live=%s → events=%s', (n, was, live, expected) => {
    expect(wantsEvents(n, was, live)).toBe(expected)
  })
  it('switches each lane independently', () => {
    expect(laneMode(100, 1000, true, true)).toBe('events')
    expect(laneMode(300, 1000, true, true)).toBe('density')   // > width / 4
    expect(laneMode(10, 1000, true, false)).toBe('density')   // events not loaded
    expect(laneMode(10, 1000, false, true)).toBe('density')
    expect(EVENT_MODE_MAX).toBe(2000)
  })
  it('rounds scales up to 1, 2 or 5 × 10^n', () => {
    expect([1, 3, 7, 12, 4000].map(niceCeil)).toEqual([1, 5, 10, 20, 5000])
  })
})

describe('events, keyboard and trace', () => {
  const events = mergeEvents([[ev('p0', 10, 1), ev('p1', 20, 2)], [ev('p0', 30, 3), ev('p1', 20, 2), ev('p2', 25, 4)]])
  it('merges, de-duplicates and sorts', () => {
    expect(events.map(e => e.offset)).toEqual([1, 2, 4, 3])
  })
  it('picks the nearest event in a lane within the tolerance', () => {
    const lane = events.filter(e => e.lane === 'p0')
    expect(nearestEvent(lane, T0 + 14, 5)?.offset).toBe(1)
    expect(nearestEvent(lane, T0 + 21, 5)).toBeNull()
  })
  it('steps ← → across lanes in time order', () => {
    expect(nextEvent(events, null, 1)?.offset).toBe(1)
    expect(nextEvent(events, null, -1)?.offset).toBe(3)
    expect(nextEvent(events, eventKey(events[1]), 1)?.offset).toBe(4)
    expect(nextEvent(events, eventKey(events[3]), 1)).toBeNull()
  })
  it('moves ↑ ↓ to the nearest event in the next lane that has one', () => {
    const order = ['p0', 'empty', 'p2', 'p1']
    expect(adjacentLaneEvent(events, events[0], order, 1)?.offset).toBe(4)   // skips the empty lane
    expect(adjacentLaneEvent(events, events[2], order, 1)?.offset).toBe(2)
    expect(adjacentLaneEvent(events, events[0], order, -1)).toBeNull()
  })
  it('builds a trace with the time since the first and the previous step', () => {
    const trace = buildTrace([ev('a', 50, 9, 'pay', 'o1'), ev('b', 10, 1, 'orders', 'o1'), ev('b', 10, 1, 'orders', 'o1')])
    expect(trace.map(s => [s.event.offset, s.sinceFirstMs, s.sincePrevMs])).toEqual([[1, 0, 0], [9, 40, 40]])
  })
})

describe('review fixes', () => {
  const withTs = (timestamp: string, offset: number, topic = 'orders', partition = 0): StreamEvent => ({
    ...ev('a', 0, offset, topic), partition, timestamp,
  })
  const baseMicros = T0 * 1000   // 10:00:00.000000

  it('reads fractional seconds of 0, 3, 6 and 9 digits as microseconds', () => {
    expect(eventMicros(withTs('2026-12-06T10:00:00Z', 1))).toBe(baseMicros)
    expect(eventMicros(withTs('2026-12-06T10:00:00.123Z', 1))).toBe(baseMicros + 123_000)
    expect(eventMicros(withTs('2026-12-06T10:00:00.123456Z', 1))).toBe(baseMicros + 123_456)
    expect(eventMicros(withTs('2026-12-06T10:00:00.123456789Z', 1))).toBe(baseMicros + 123_456)   // truncated
  })

  it('orders events in the same millisecond by microseconds', () => {
    const late = withTs('2026-12-06T10:00:00.123900Z', 2)
    const early = withTs('2026-12-06T10:00:00.123100Z', 1)
    expect(eventTime(late)).toBe(eventTime(early))
    expect(compareEvents(early, late)).toBeLessThan(0)
    expect(mergeEvents([[late, early]]).map(e => e.offset)).toEqual([1, 2])
  })

  it('breaks ties by topic in code-unit order, then partition, then offset', () => {
    const t = '2026-12-06T10:00:00.000Z'
    expect(compareEvents(withTs(t, 1, 'B'), withTs(t, 1, 'a'))).toBeLessThan(0)   // 'B' (66) < 'a' (97)
    expect(compareEvents(withTs(t, 1, 'orders', 0), withTs(t, 1, 'orders', 1))).toBeLessThan(0)
    expect(compareEvents(withTs(t, 1, 'orders', 1), withTs(t, 2, 'orders', 1))).toBeLessThan(0)
  })

  it('keeps pinned lanes first and in the visible set when capping', () => {
    const lanes = Array.from({ length: 53 }, (_, i) => ({ lane: `l${i}`, total: i }))
    const ordered = orderLanes(lanes, { pinned: ['l0'], hidden: [], order: [] })
    const { visible, overflow } = capLanes(ordered)
    expect(visible[0]).toBe('l0')
    expect(visible).toHaveLength(50)
    expect(overflow).toHaveLength(3)
    expect(overflow).not.toContain('l0')
  })

  it('zooms without dividing by zero at width 0 and on a degenerate view', () => {
    const limits = { minMs: 100, maxMs: 10_000 }
    const z0 = zoomView({ t0: T0, t1: T0 + 1000 }, 0.5, 0, 0, limits)
    expect(Number.isFinite(z0.t0) && Number.isFinite(z0.t1)).toBe(true)
    expect(z0.t1 - z0.t0).toBe(500)
    const d = zoomView({ t0: T0, t1: T0 }, 2, 0, 1000, limits)
    expect(d.t1 - d.t0).toBe(100)   // span clamped to minMs
    expect(Number.isFinite(d.t0)).toBe(true)
  })

  it('returns the view unchanged for a non-finite factor, and wheel delta counts as 1', () => {
    const v = { t0: T0, t1: T0 + 1000 }
    expect(zoomView(v, Number.NaN, 250, 1000, { minMs: 100, maxMs: 10_000 })).toBe(v)
    expect(wheelFactor(Number.NaN)).toBe(1)
  })

  it('requests no chunks for a non-finite bound', () => {
    expect(streamChunks(Number.NaN, T0, 60, T0 + 1e9)).toEqual([])
    expect(streamChunks(T0, Number.POSITIVE_INFINITY, 60, T0 + 1e9)).toEqual([])
  })

  it('ends a chunk exactly at now when now sits on a bucket boundary', () => {
    const step = 60
    const w = chunkWidthMs(step)
    expect(chunkEndFor(w * 10, step, w * 10 + 120_000)).toBe(w * 10 + 120_000)
    expect(chunkEndFor(w * 10, step, w * 10)).toBe(w * 10 + 60_000)   // at least one bucket
  })

  it('nextEvent returns null for an unknown key and has nothing before the first event', () => {
    const evs = mergeEvents([[ev('p0', 10, 1), ev('p1', 20, 2)]])
    expect(nextEvent(evs, 'orders:0:999', 1)).toBeNull()
    expect(nextEvent(evs, 'orders:0:999', -1)).toBeNull()
    expect(nextEvent(evs, eventKey(evs[0]), -1)).toBeNull()
  })

  it('gives equal timestamps from different lanes zero deltas', () => {
    const trace = buildTrace([ev('a', 10, 1), ev('b', 10, 2)])
    expect(trace.map(s => [s.event.lane, s.sinceFirstMs, s.sincePrevMs])).toEqual([['a', 0, 0], ['b', 0, 0]])
  })

  it('keeps the last payload when two events share a key', () => {
    const merged = mergeEvents([[{ ...ev('a', 10, 1), preview: 'old' }], [{ ...ev('a', 10, 1), preview: 'new' }]])
    expect(merged).toHaveLength(1)
    expect(merged[0].preview).toBe('new')
  })
})

describe('I4: live merge cost', () => {
  const many = (n: number, start = 0) => Array.from({ length: n }, (_, i) => ev('p0', ((i * 7919) % n) + start, start + i))

  it('computes each sort key once per event, however often the events are merged', () => {
    const events = many(1000)
    const parse = vi.spyOn(Date, 'parse')
    try {
      mergeEvents([events])
      expect(parse.mock.calls.length).toBeLessThanOrEqual(events.length)
      const once = parse.mock.calls.length
      mergeEvents([events])
      mergeSortedEvents(mergeEvents([events.slice(0, 500)]), mergeEvents([events.slice(500)]))
      expect(parse.mock.calls.length).toBe(once)
    } finally {
      parse.mockRestore()
    }
  })

  it('merges two sorted lists linearly, taking a shared event from the second', () => {
    const a = mergeEvents([[ev('p0', 10, 1), ev('p0', 30, 3)]])
    const shared = { ...ev('p0', 30, 3), preview: 'live' }
    const b = mergeEvents([[ev('p0', 20, 2), shared, ev('p0', 40, 4)]])
    const merged = mergeSortedEvents(a, b)
    expect(merged.map(e => e.offset)).toEqual([1, 2, 3, 4])
    expect(merged[2]).toBe(shared)
  })

  it('takes a shared event from the first list when preferA says so', () => {
    const chunk = { ...ev('p0', 30, 3), dimmed: true }
    const live = { ...ev('p0', 30, 3), dimmed: false }
    const merged = mergeSortedEvents([ev('p0', 10, 1), chunk], [live, ev('p0', 40, 4)], (a, b) => a.dimmed === true && b.dimmed === false)
    expect(merged.map(e => e.offset)).toEqual([1, 3, 4])
    expect(merged[1]).toBe(chunk)
  })

  it('slices the events in a range by binary search', () => {
    const sorted = mergeEvents([[ev('p0', 10, 1), ev('p0', 20, 2), ev('p0', 30, 3)]])
    expect(eventsInRange(sorted, T0 + 10, T0 + 30).map(e => e.offset)).toEqual([1, 2])
    expect(eventsInRange(sorted, T0, T0 + 100)).toBe(sorted)
    expect(eventsInRange(sorted, T0 + 31, T0 + 100)).toEqual([])
  })

  it('keeps the live buffer sorted incrementally: appends, a capped prefix drop and a replaced buffer', () => {
    let seq = 0
    const entry = (e: StreamEvent): LiveEntry => ({ event: e, arrivedAt: 0, seq: seq++ })
    const buf: LiveEntry[] = [entry(ev('p0', 50, 5)), entry(ev('p0', 10, 1))]
    const sorter = new SortedLiveEvents()
    expect(sorter.update(buf).map(e => e.offset)).toEqual([1, 5])
    const same = sorter.update(buf)
    expect(sorter.update(buf)).toBe(same)                               // nothing new: the same array
    buf.push(entry(ev('p0', 30, 3)), entry(ev('p0', 5, 0)))
    expect(sorter.update(buf).map(e => e.offset)).toEqual([0, 1, 3, 5])
    buf.splice(0, 2)                                                    // the cap drops the oldest arrivals (offsets 5 and 1)
    buf.push(entry(ev('p0', 40, 4)))
    expect(sorter.update(buf).map(e => e.offset)).toEqual([0, 3, 4])
    const kept = [buf[0], buf[2]]                                       // a prune replaces the array
    expect(sorter.update(kept).map(e => e.offset)).toEqual([3, 4])
    kept.push(entry(ev('p0', 1, 9)))
    expect(sorter.update(kept).map(e => e.offset)).toEqual([9, 3, 4])
  })
})

describe('minimalManualOrder', () => {
  const lanes = ['a', 'b', 'c', 'd', 'e'].map((lane, i) => ({ lane, total: 10 - i }))
  const resolve = (manual: string[]) => orderLanes(lanes, { pinned: [], hidden: [], order: manual })
  it('stores only what had to move', () => {
    expect(minimalManualOrder(['a', 'b', 'c', 'd', 'e'], resolve)).toEqual([])
    expect(minimalManualOrder(moveLane(['a', 'b', 'c', 'd', 'e'], 'd', 'a'), resolve)).toEqual(['d'])
    expect(minimalManualOrder(moveLane(['a', 'b', 'c', 'd', 'e'], 'e', 'c'), resolve)).toEqual(['a', 'b', 'e'])
  })
})
