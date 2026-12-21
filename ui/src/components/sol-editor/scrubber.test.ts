import { describe, expect, it } from 'vitest'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_NEUTRAL, SOL_TAG_PALETTE } from '../sol-colors'
import { EXAMPLE_EXTRAS, wholePiece, recordedOf } from './testFixtures'
import { dryRunLog, mergedSchedule, recordedAt, sessionSchedule, warpBands, type ScheduledEvent } from './scrubber'

/** A segment over one event with no recorded source (index `at`): its edges fall back to `originalMs`. */
const seg = (
  kind: SolSegment['kind'], label: string | null, element: number | null, originalMs: number, replayedMs: number, at = 0,
): SolSegment => ({ kind, label, element, from: at, to: at + 1, count: 1, firstTs: null, lastTs: null, originalMs, replayedMs })
/** A segment over reshaped events [from, to); `count` defaults to the shown events (larger = cut by the cap). */
const span = (
  kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number,
  originalMs: number, replayedMs: number, count = to - from,
): SolSegment => ({ kind, label, element, from, to, count, firstTs: null, lastTs: null, originalMs, replayedMs })
/** Recorded events at the given ms offsets from 2026-01-01T00:00:00Z. */
const recordedAtMs = (offsets: number[]) =>
  offsets.map((ms, i) => ({ event: `r${i}`, ts: new Date(Date.parse('2026-01-01T00:00:00Z') + ms).toISOString(), topic: 't', partition: 0, offset: i }))

const example = (over: Partial<SolSequenceExample> = {}): SolSequenceExample => ({
  entityId: 'o1', events: [], tags: {}, matched: true, truncated: false, segments: [], timestamps: [],
  originalTotalMs: 0, replayedTotalMs: 0, ...EXAMPLE_EXTRAS, pieces: wholePiece(0), ...over,
})

// Element numbers deliberately differ from segment indices (0, 1, 2) to pin which one a band carries.
const CUT_SEGMENTS = [
  seg('prefix', null, null, 2000, 2000, 0),
  seg('gap', null, 5, 60000, 0, 1),
  seg('tag', 'checkout', 9, 1000, 1000, 2),
]

describe('warpBands', () => {
  it('lays segments end to end on both tracks', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS, originalTotalMs: 63000 }), {})
    expect(bands.map((b) => b.rec0)).toEqual([0, 2000, 62000])
    expect(bands.map((b) => b.rec1)).toEqual([2000, 62000, 63000])
    expect(bands.map((b) => b.rep0)).toEqual([0, 2000, 2000])
    expect(bands.map((b) => b.rep1)).toEqual([2000, 2000, 3000])
  })

  it('labels prefix, gap and tag bands and colours only tags from tagColors', () => {
    const tagColors = { checkout: SOL_TAG_PALETTE[1] }
    const bands = warpBands(example({ segments: CUT_SEGMENTS, originalTotalMs: 63000 }), tagColors)
    expect(bands.map((b) => b.label)).toEqual(['Prefix', '⋯', 'checkout'])
    expect(bands.map((b) => b.colour)).toEqual([SOL_NEUTRAL, SOL_NEUTRAL, SOL_TAG_PALETTE[1]])
  })

  it('sets segment to the index of the segment in ex.segments', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS, originalTotalMs: 63000 }), {})
    expect(bands.map((b) => b.segment)).toEqual([0, 1, 2])
  })

  it('makes one neutral Session band with a null segment for an unmatched example', () => {
    const bands = warpBands(example({ originalTotalMs: 5000, replayedTotalMs: 4000 }), {})
    expect(bands).toEqual([{
      segment: null, label: 'Session', colour: SOL_NEUTRAL, rec0: 0, rec1: 5000, rep0: 0, rep1: 4000,
    }])
  })
})

describe('warpBands from recorded timestamps', () => {
  it('leaves a dropped prefix bare up to the first kept record\'s predecessor', () => {
    // replace PREFIX with null: p0@0 and p1@5s are gone, a@10s and b@12s replay.
    const ex = example({
      events: ['a', 'b'], recorded: recordedAtMs([0, 5000, 10000, 12000]), sources: [2, 3],
      segments: [span('tag', 'a', 0, 0, 1, 5000, 0), span('gap', null, 1, 1, 2, 2000, 2000)],
      originalTotalMs: 12000, replayedTotalMs: 2000,
    })
    const bands = warpBands(ex, {})
    // [0, 5s] (p0 to p1) is bare: no kept event covers it.
    expect(bands.map((b) => [b.rec0, b.rec1])).toEqual([[5000, 10000], [10000, 12000]])
    expect(bands.map((b) => [b.rep0, b.rep1])).toEqual([[0, 0], [0, 2000]])
  })

  it('counts a copied record once', () => {
    // match a >> X(x) >> y / replace X with X >> X: x@3s is replayed twice.
    const ex = example({
      events: ['a', 'x', 'x', 'y'], recorded: recordedAtMs([0, 3000, 4000]), sources: [0, 1, 1, 2],
      segments: [span('prefix', null, null, 0, 1, 0, 0), span('tag', 'X', 1, 1, 3, 6000, 3000), span('suffix', null, null, 3, 4, 1000, 1000)],
      originalTotalMs: 4000, replayedTotalMs: 4000,
    })
    const bands = warpBands(ex, {})
    expect(bands.map((b) => [b.rec0, b.rec1])).toEqual([[0, 0], [0, 3000], [3000, 4000]])
    expect(bands.reduce((n, b) => n + b.rec1 - b.rec0, 0)).toBeLessThanOrEqual(ex.originalTotalMs)
  })

  it('keeps a truncated example within the recorded total', () => {
    // 80 of 101 records shown; the gap runs past the cap (count 60 > 40 shown).
    const offsets = Array.from({ length: 80 }, (_, i) => i * 1000)
    const ex = example({
      events: offsets.map(() => 'e'), recorded: recordedAtMs(offsets), recordedTruncated: true, truncated: true,
      sources: offsets.map((_, i) => i),
      segments: [span('prefix', null, null, 0, 40, 39000, 39000), span('gap', null, 1, 40, 80, 70000, 0, 60)],
      originalTotalMs: 100000, replayedTotalMs: 39000,
    })
    const bands = warpBands(ex, {})
    expect(bands[0]).toMatchObject({ rec0: 0, rec1: 39000 })
    expect(bands[1]).toMatchObject({ rec0: 39000, rec1: 100000 })
    for (const b of bands) {
      expect(b.rec0).toBeGreaterThanOrEqual(0)
      expect(b.rec1).toBeLessThanOrEqual(ex.originalTotalMs)
      expect(b.rec1).toBeGreaterThanOrEqual(b.rec0)
    }
  })

  it('falls back to recorded gaps for a synthetic event', () => {
    const ex = example({
      events: ['a', 'n', 'b'], recorded: recordedAtMs([0, 3000]), sources: [0, null, 1],
      segments: [span('tag', 'a', 0, 0, 1, 0, 0), span('tag', 'N', 1, 1, 2, 0, 500), span('tag', 'b', 2, 2, 3, 3000, 3000)],
      originalTotalMs: 3000, replayedTotalMs: 3500,
    })
    expect(warpBands(ex, {}).map((b) => [b.rec0, b.rec1])).toEqual([[0, 0], [0, 0], [0, 3000]])
  })

  it('maps the playhead in a cut band to that band\'s recorded end', () => {
    // a@0, then a cut gap c1@1s c2@50s (paced to 0), then b@51s.
    const ex = example({
      events: ['a', 'c1', 'c2', 'b'], recorded: recordedAtMs([0, 1000, 50000, 51000]), sources: [0, 1, 2, 3],
      segments: [span('prefix', null, null, 0, 1, 0, 2000), span('gap', null, 1, 1, 3, 50000, 0), span('tag', 'b', 2, 3, 4, 1000, 1000)],
      originalTotalMs: 51000, replayedTotalMs: 3000,
    })
    const bands = warpBands(ex, {})
    expect(bands[1]).toMatchObject({ rec0: 0, rec1: 50000, rep0: 2000, rep1: 2000 })
    expect(bands[2].rec0).toBe(50000)
    expect(recordedAt(bands, 2000)).toBe(50000)
    let prev = -Infinity
    for (let t = 0; t <= 3000; t += 50) {
      const r = recordedAt(bands, t)
      expect(Number.isFinite(r)).toBe(true)
      expect(r).toBeGreaterThanOrEqual(prev)
      prev = r
    }
  })
})

describe('warpBands start at the record before a segment', () => {
  it('starts every kind at the record before its first sourced event', () => {
    // match A >> * >> B: A@0, x@1s, y@2s, B@5s.
    const ex = example({
      events: ['A', 'x', 'y', 'B'], recorded: recordedAtMs([0, 1000, 2000, 5000]), sources: [0, 1, 2, 3],
      segments: [span('tag', 'A', 0, 0, 1, 0, 0), span('gap', null, 1, 1, 3, 2000, 2000), span('tag', 'B', 2, 3, 4, 3000, 3000)],
      originalTotalMs: 5000, replayedTotalMs: 5000,
    })
    expect(warpBands(ex, {}).map((b) => [b.rec0, b.rec1])).toEqual([[0, 0], [0, 2000], [2000, 5000]])
  })

  it('skips a synthetic first event to find the first sourced one', () => {
    // a@0, b@4s; the tag segment starts with a synthetic n, then b.
    const ex = example({
      events: ['a', 'n', 'b'], recorded: recordedAtMs([0, 4000]), sources: [0, null, 1],
      segments: [span('tag', 'a', 0, 0, 1, 0, 0), span('tag', 'B', 1, 1, 3, 4000, 4000)],
      originalTotalMs: 4000, replayedTotalMs: 4000,
    })
    expect(warpBands(ex, {}).map((b) => [b.rec0, b.rec1])).toEqual([[0, 0], [0, 4000]])
  })

  it.each(['gap', 'tag'] as const)('gives an empty %s segment a zero-width band at the previous edge', (kind) => {
    // A@0 B@3s C@5s; the element between B and C matched nothing (from == to == 2).
    const ex = example({
      events: ['A', 'B', 'C'], recorded: recordedAtMs([0, 3000, 5000]), sources: [0, 1, 2],
      segments: [
        span('tag', 'A', 0, 0, 1, 0, 0), span('tag', 'B', 1, 1, 2, 3000, 3000),
        span(kind, kind === 'tag' ? 'E' : null, 2, 2, 2, 0, 0), span('tag', 'C', 3, 2, 3, 2000, 2000),
      ],
      originalTotalMs: 5000, replayedTotalMs: 5000,
    })
    const bands = warpBands(ex, {})
    expect(bands[2]).toMatchObject({ rec0: 3000, rec1: 3000, rep0: 3000, rep1: 3000 })
    expect(bands[3]).toMatchObject({ rec0: 3000, rec1: 5000 })
  })

  it('bands a suffix from the record before it to its last record', () => {
    // match a >> b, then the suffix c@4s d@6s.
    const ex = example({
      events: ['a', 'b', 'c', 'd'], recorded: recordedAtMs([0, 1000, 4000, 6000]), sources: [0, 1, 2, 3],
      segments: [span('tag', 'a', 0, 0, 1, 0, 0), span('tag', 'b', 1, 1, 2, 1000, 1000), span('suffix', null, null, 2, 4, 5000, 5000)],
      originalTotalMs: 6000, replayedTotalMs: 6000,
    })
    const bands = warpBands(ex, {})
    expect(bands[2]).toMatchObject({ segment: 2, label: 'Suffix', colour: SOL_NEUTRAL, rec0: 1000, rec1: 6000, rep0: 1000, rep1: 6000 })
  })
})

describe('recordedAt', () => {
  it('is 0 with no bands', () => {
    expect(recordedAt([], 500)).toBe(0)
  })

  it('maps the replayed playhead to the recorded position inside a band', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS, originalTotalMs: 63000 }), {})
    expect(recordedAt(bands, 1000)).toBe(1000)
    expect(recordedAt(bands, 2500)).toBe(62500)
  })

  it('maps a cut band to its recorded end', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS, originalTotalMs: 63000 }), {})
    expect(recordedAt(bands, 2000)).toBe(62000)
  })

  it('clamps to the ends of the session', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS, originalTotalMs: 63000 }), {})
    expect(recordedAt(bands, -5)).toBe(0)
    expect(recordedAt(bands, 99_999)).toBe(63000)
  })

  it('stays finite when the whole replay is cut', () => {
    const bands = warpBands(example({ segments: [seg('tag', 'a', 0, 4000, 0, 0), seg('gap', null, 1, 1000, 0, 1)] }), {})
    expect(bands[bands.length - 1].rep1).toBe(0)
    expect(Number.isFinite(recordedAt(bands, 0))).toBe(true)
  })
})

describe('sessionSchedule', () => {
  it('keeps synthetic events and marks past-cap sources as sent without a record', () => {
    const recorded = recordedOf(['a', 'b'])
    const schedule = sessionSchedule(example({
      entityId: 'o9', events: ['a', 'synth', 'b', 'late'], offsetsMs: [0, 1000, 2000, 3000],
      sources: [0, null, 1, 7], recorded,
    }))
    expect(schedule.map((s) => [s.entityId, s.index, s.atMs, s.event, s.sent])).toEqual([
      ['o9', 0, 0, 'a', true], ['o9', 1, 1000, 'synth', false], ['o9', 2, 2000, 'b', true], ['o9', 3, 3000, 'late', true],
    ])
    expect(schedule.map((s) => s.source)).toEqual([recorded[0], null, recorded[1], null])
  })
})

describe('mergedSchedule', () => {
  const T = '2026-01-01T00:00:00Z'
  const at = (ts: string) => recordedOf(['a'], ts)

  it('shifts each session by its first recorded ts over speed', () => {
    const e1 = example({ entityId: 'e1', events: ['a'], offsetsMs: [0], sources: [0], recorded: at(T) })
    const e2 = example({
      entityId: 'e2', events: ['a'], offsetsMs: [0], sources: [0],
      recorded: recordedOf(['a'], new Date(Date.parse(T) + 10_000).toISOString()),
    })
    const merged = mergedSchedule([e1, e2], 2)
    expect(merged.find((s) => s.entityId === 'e2')!.atMs).toBe(5000)
    expect(merged.find((s) => s.entityId === 'e1')!.atMs).toBe(0)
  })

  it('drops synthetic events and examples with no sourced events', () => {
    const real = example({ entityId: 'r', events: ['a', 'x'], offsetsMs: [0, 500], sources: [0, null], recorded: at(T) })
    const none = example({ entityId: 'n', events: ['a'], offsetsMs: [0], sources: [null], recorded: at(T) })
    const merged = mergedSchedule([real, none], 1)
    expect(merged.map((s) => [s.entityId, s.event])).toEqual([['r', 'a']])
  })

  it('keeps a sent event whose record is past the cap, with a null source', () => {
    const capped = example({
      entityId: 'c', events: ['a', 'late'], offsetsMs: [0, 500], sources: [0, 5], recorded: at(T),
    })
    const merged = mergedSchedule([capped], 1)
    expect(merged.map((s) => [s.index, s.event, s.source, s.sent])).toEqual([
      [0, 'a', at(T)[0], true], [1, 'late', null, true],
    ])
  })

  it('breaks ties by entity id then index', () => {
    const base = { events: ['a', 'b'], offsetsMs: [0, 0], sources: [0, 1], recorded: recordedOf(['a', 'b'], T) }
    const merged = mergedSchedule([example({ ...base, entityId: 'z' }), example({ ...base, entityId: 'm' })], 1)
    expect(merged.map((s) => [s.entityId, s.index])).toEqual([['m', 0], ['m', 1], ['z', 0], ['z', 1]])
  })

  it('skips an example whose first recorded ts is unparsable and keeps the others', () => {
    const bad = example({
      entityId: 'bad', events: ['a'], offsetsMs: [0], sources: [0],
      recorded: [{ event: 'a', ts: 'not-a-date', topic: 't', partition: 0, offset: 0 }],
    })
    const e1 = example({ entityId: 'e1', events: ['a'], offsetsMs: [0], sources: [0], recorded: at(T) })
    const e2 = example({
      entityId: 'e2', events: ['a'], offsetsMs: [0], sources: [0],
      recorded: recordedOf(['a'], new Date(Date.parse(T) + 10_000).toISOString()),
    })
    const merged = mergedSchedule([bad, e1, e2], 1)
    expect(merged.some((s) => s.entityId === 'bad')).toBe(false)
    expect(merged.find((s) => s.entityId === 'e2')!.atMs).toBe(10_000)
  })

  it('treats a non-positive or non-finite speed as 1', () => {
    const e1 = example({ entityId: 'e1', events: ['a'], offsetsMs: [0], sources: [0], recorded: at(T) })
    const e2 = example({
      entityId: 'e2', events: ['a'], offsetsMs: [0], sources: [0],
      recorded: recordedOf(['a'], new Date(Date.parse(T) + 10_000).toISOString()),
    })
    for (const speed of [0, -2, Infinity, NaN]) {
      const merged = mergedSchedule([e1, e2], speed)
      expect(merged.find((s) => s.entityId === 'e2')!.atMs, `speed ${speed}`).toBe(10_000)
    }
  })
})

describe('dryRunLog', () => {
  const schedule: ScheduledEvent[] = [
    { entityId: 'o1', index: 0, atMs: 0, event: 'a', source: recordedOf(['a'])[0], sent: true },
    { entityId: 'o1', index: 1, atMs: 1000, event: 'synth', source: null, sent: false },
    { entityId: 'o1', index: 2, atMs: 2000, event: 'b', source: recordedOf(['b'])[0], sent: true },
  ]

  it('marks sent, not-sent and next events around the playhead', () => {
    const rows = dryRunLog(schedule, 1500)
    expect(rows.map((r) => [r.atMs, r.event, r.status, r.note])).toEqual([
      [0, 'a', 'sent', ''], [1000, 'synth', 'not-sent', 'synthetic — not sent'], [2000, 'b', 'next', 'in 0.5s'],
    ])
    expect(rows[0].where).toBe('t p0 #0 → t')
    expect(rows[1].where).toBe('')
  })

  it('shows a sent event past the cap as sent with no position', () => {
    const rows = dryRunLog([{ entityId: 'o1', index: 0, atMs: 0, event: 'x', source: null, sent: true }], 10)
    expect(rows[0]).toMatchObject({ status: 'sent', where: '', note: 'beyond the shown events' })
  })

  it('carries the entity of each row, also on ties', () => {
    const tie: ScheduledEvent[] = [
      { entityId: 'o1', index: 0, atMs: 100, event: 'a', source: recordedOf(['a'])[0], sent: true },
      { entityId: 'o2', index: 0, atMs: 100, event: 'a', source: recordedOf(['a'])[0], sent: true },
    ]
    expect(dryRunLog(tie, 100).map((r) => r.entityId)).toEqual(['o1', 'o2'])
  })

  it('returns nothing for an empty schedule', () => {
    expect(dryRunLog([], 0)).toEqual([])
    expect(mergedSchedule([], 1)).toEqual([])
  })

  it('shows only the next event when the playhead is before the first', () => {
    const rows = dryRunLog(schedule, -1)
    expect(rows.map((r) => [r.event, r.status, r.note])).toEqual([['a', 'next', 'in 0s']])
  })

  it('shows the last events and no next one after the last event', () => {
    const rows = dryRunLog(schedule, 5000)
    expect(rows.map((r) => [r.event, r.status])).toEqual([['a', 'sent'], ['synth', 'not-sent'], ['b', 'sent']])
  })

  it('returns no past rows when before is 0', () => {
    const rows = dryRunLog(schedule, 1500, 0)
    expect(rows.map((r) => [r.event, r.status])).toEqual([['b', 'next']])
  })
})
