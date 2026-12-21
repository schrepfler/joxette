import { describe, expect, it } from 'vitest'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_NEUTRAL, SOL_TAG_PALETTE } from '../sol-colors'
import { EXAMPLE_EXTRAS, recordedOf } from './testFixtures'
import { dryRunLog, mergedSchedule, recordedAt, sessionSchedule, warpBands } from './scrubber'

const seg = (
  kind: SolSegment['kind'], label: string | null, element: number | null, originalMs: number, replayedMs: number,
): SolSegment => ({ kind, label, element, from: 0, to: 0, count: 0, firstTs: null, lastTs: null, originalMs, replayedMs })

const example = (over: Partial<SolSequenceExample> = {}): SolSequenceExample => ({
  entityId: 'o1', events: [], tags: {}, matched: true, truncated: false, segments: [], timestamps: [],
  originalTotalMs: 0, replayedTotalMs: 0, ...EXAMPLE_EXTRAS, ...over,
})

const CUT_SEGMENTS = [
  seg('prefix', null, null, 2000, 2000),
  seg('gap', null, 1, 60000, 0),
  seg('tag', 'checkout', 2, 1000, 1000),
]

describe('warpBands', () => {
  it('lays segments end to end on both tracks', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS }), {})
    expect(bands.map((b) => b.rec0)).toEqual([0, 2000, 62000])
    expect(bands.map((b) => b.rec1)).toEqual([2000, 62000, 63000])
    expect(bands.map((b) => b.rep0)).toEqual([0, 2000, 2000])
    expect(bands.map((b) => b.rep1)).toEqual([2000, 2000, 3000])
  })

  it('labels prefix, gap and tag bands and colours only tags from tagColors', () => {
    const tagColors = { checkout: SOL_TAG_PALETTE[1] }
    const bands = warpBands(example({ segments: CUT_SEGMENTS }), tagColors)
    expect(bands.map((b) => b.label)).toEqual(['Prefix', '⋯', 'checkout'])
    expect(bands.map((b) => b.segment)).toEqual([null, 1, 2])
    expect(bands.map((b) => b.colour)).toEqual([SOL_NEUTRAL, SOL_NEUTRAL, SOL_TAG_PALETTE[1]])
  })

  it('makes one neutral Session band for an unmatched example', () => {
    const bands = warpBands(example({ originalTotalMs: 5000, replayedTotalMs: 4000 }), {})
    expect(bands).toEqual([{
      segment: null, label: 'Session', colour: SOL_NEUTRAL, rec0: 0, rec1: 5000, rep0: 0, rep1: 4000,
    }])
  })
})

describe('recordedAt', () => {
  it('maps the replayed playhead to the recorded position inside a band', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS }), {})
    expect(recordedAt(bands, 1000)).toBe(1000)
    expect(recordedAt(bands, 2500)).toBe(62500)
  })

  it('maps a cut band to its recorded end', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS }), {})
    expect(recordedAt(bands, 2000)).toBe(62000)
  })

  it('clamps to the ends of the session', () => {
    const bands = warpBands(example({ segments: CUT_SEGMENTS }), {})
    expect(recordedAt(bands, -5)).toBe(0)
    expect(recordedAt(bands, 99_999)).toBe(63000)
  })

  it('stays finite when the whole replay is cut', () => {
    const bands = warpBands(example({ segments: [seg('tag', 'a', 0, 4000, 0), seg('gap', null, 1, 1000, 0)] }), {})
    expect(bands[bands.length - 1].rep1).toBe(0)
    expect(Number.isFinite(recordedAt(bands, 0))).toBe(true)
  })
})

describe('sessionSchedule', () => {
  it('keeps synthetic events and drops sources past the recorded cap', () => {
    const recorded = recordedOf(['a', 'b'])
    const schedule = sessionSchedule(example({
      entityId: 'o9', events: ['a', 'synth', 'b', 'late'], offsetsMs: [0, 1000, 2000, 3000],
      sources: [0, null, 1, 7], recorded,
    }))
    expect(schedule.map((s) => [s.entityId, s.index, s.atMs, s.event])).toEqual([
      ['o9', 0, 0, 'a'], ['o9', 1, 1000, 'synth'], ['o9', 2, 2000, 'b'], ['o9', 3, 3000, 'late'],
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

  it('breaks ties by entity id then index', () => {
    const base = { events: ['a', 'b'], offsetsMs: [0, 0], sources: [0, 1], recorded: recordedOf(['a', 'b'], T) }
    const merged = mergedSchedule([example({ ...base, entityId: 'z' }), example({ ...base, entityId: 'm' })], 1)
    expect(merged.map((s) => [s.entityId, s.index])).toEqual([['m', 0], ['m', 1], ['z', 0], ['z', 1]])
  })
})

describe('dryRunLog', () => {
  const schedule = [
    { entityId: 'o1', index: 0, atMs: 0, event: 'a', source: recordedOf(['a'])[0] },
    { entityId: 'o1', index: 1, atMs: 1000, event: 'synth', source: null },
    { entityId: 'o1', index: 2, atMs: 2000, event: 'b', source: recordedOf(['b'])[0] },
  ]

  it('marks sent, not-sent and next events around the playhead', () => {
    const rows = dryRunLog(schedule, 1500)
    expect(rows.map((r) => [r.atMs, r.event, r.status, r.note])).toEqual([
      [0, 'a', 'sent', ''], [1000, 'synth', 'not-sent', 'synthetic — not sent'], [2000, 'b', 'next', 'in 0.5s'],
    ])
    expect(rows[0].where).toBe('t p0 #0 → t')
    expect(rows[1].where).toBe('')
  })

  it('shows a source past the cap as not sent with no position', () => {
    const rows = dryRunLog([{ entityId: 'o1', index: 0, atMs: 0, event: 'x', source: null }], 10)
    expect(rows[0]).toMatchObject({ status: 'not-sent', where: '' })
  })
})
