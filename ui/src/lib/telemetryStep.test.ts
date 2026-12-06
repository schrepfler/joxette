import { describe, it, expect } from 'vitest'
import {
  chooseStep, chunkSpanSeconds, chunkStartFor, chunkEndFor, chunksFor, seriesChunkKey, mergeBuckets,
  formatStep, RETENTION_SECONDS, chunkRequestStart,
  densifyBuckets, pruneExtras, timeToLogical, logicalToTime, toSeconds,
} from './telemetryStep'

describe('chooseStep', () => {
  it.each([
    [60, 1000, 10],
    [3600, 1000, 10],          // 7.2 s/pt → 10 s
    [7200, 1000, 30],          // 14.4 → 30 s
    [6 * 3600, 1000, 60],      // 43.2 → 1 m
    [86_400, 1000, 300],       // 172.8 → 5 m
    [7 * 86_400, 1000, 3600],  // 1209.6 → 1 h
    [90 * 86_400, 1000, 21600],
    [90 * 86_400, 200, 86_400],
  ])('span %is over %ipx → step %is', (span, width, step) => {
    expect(chooseStep(span, width)).toBe(step)
  })

  it.each([[10, '10s'], [30, '30s'], [60, '1m'], [900, '15m'], [3600, '1h'], [21600, '6h'], [86_400, '1d']])(
    'formats %is as %s', (s, label) => expect(formatStep(s)).toBe(label))
})

describe('chunks', () => {
  const NOW = 1_000_000

  it('aligns chunks to 500 steps since the epoch', () => {
    expect(chunkSpanSeconds(10)).toBe(5000)
    expect(chunkStartFor(12_345, 10)).toBe(10_000)
    expect(chunkStartFor(12_345, 60)).toBe(0)
  })

  it('ends the newest chunk at the bucket after now', () => {
    expect(chunkEndFor(995_000, 10, 997_003)).toBe(997_010)
    expect(chunkEndFor(990_000, 10, 997_003)).toBe(995_000)
  })

  it.each([
    ['inside one chunk, far from both edges', 12_000, 13_000, [10_000]],
    ['near the left edge → adds the previous chunk', 10_100, 10_900, [5_000, 10_000]],
    ['near the right edge → adds the next chunk', 14_000, 14_500, [10_000, 15_000]],
    ['spanning two chunks', 13_000, 17_000, [10_000, 15_000]],
  ])('%s', (_label, from, to, expected) => {
    expect(chunksFor(from, to, 10, NOW)).toEqual(expected)
  })

  it('never requests future chunks or chunks past retention', () => {
    expect(chunksFor(998_000, 999_900, 10, 999_950)).toEqual([995_000])   // the next chunk would be in the future
    const old = NOW - RETENTION_SECONDS - 100_000
    expect(chunksFor(old, old + 1000, 10, NOW).every(c => c + 5000 > NOW - RETENTION_SECONDS)).toBe(true)
  })

  it('clamps the request start of the oldest chunk to now - retention', () => {
    const oldest = chunksFor(NOW - RETENTION_SECONDS + 100, NOW - RETENTION_SECONDS + 200, 10, NOW)[0]
    expect(oldest).toBeLessThan(NOW - RETENTION_SECONDS)
    expect(chunkRequestStart(oldest, NOW)).toBe(NOW - RETENTION_SECONDS)
    expect(chunkRequestStart(995_000, NOW)).toBe(995_000)
  })

  it('keys chunks by series, step and chunk start', () => {
    const spec = { name: 'joxette.messages.written', tags: { topic: 'orders' } }
    expect(seriesChunkKey(spec, 10, 10_000)).toEqual(['telemetry', 'series', 'joxette.messages.written|topic=orders', 10, 10_000])
    expect(seriesChunkKey(spec, 30, 0)).not.toEqual(seriesChunkKey(spec, 10, 0))
  })

  it('merges chunks sorted by time, later chunks winning', () => {
    const b = (t: string, value: number | null) => ({ t, value, min: null, max: null })
    expect(mergeBuckets([[b('1970-01-01T00:00:20Z', 2)], [b('1970-01-01T00:00:10Z', 1), b('1970-01-01T00:00:20Z', 3)]]))
      .toEqual([b('1970-01-01T00:00:10Z', 1), b('1970-01-01T00:00:20Z', 3)])
  })
})

describe('densifyBuckets / pruneExtras / grid mapping', () => {
  const b = (sec: number, value: number | null = 1) => ({ t: new Date(sec * 1000).toISOString(), value, min: value, max: value })

  it('fills a hole with null buckets and keeps existing nulls', () => {
    const out = densifyBuckets([b(100), b(110, null), b(140)], 10)
    expect(out.map(x => toSeconds(x.t))).toEqual([100, 110, 120, 130, 140])
    expect(out.map(x => x.value)).toEqual([1, null, null, null, 1])
  })

  it('leaves a contiguous series and short inputs unchanged', () => {
    const c = [b(0), b(10), b(20)]
    expect(densifyBuckets(c, 10)).toEqual(c)
    expect(densifyBuckets([b(5)], 10)).toHaveLength(1)
    expect(densifyBuckets([], 10)).toEqual([])
  })

  it('prunes only the times the chunks contain', () => {
    const extras = new Map([[100, b(100)], [110, b(110)], [200, b(200)]])
    pruneExtras(extras, [b(90), b(100)])
    expect([...extras.keys()]).toEqual([110, 200])
  })

  it('maps time to logical and back using the grid step', () => {
    const lr = timeToLogical({ from: 1100, to: 1300 }, 1000, 10)
    expect(lr).toEqual({ from: 10, to: 30 })
    expect(logicalToTime(lr, 1000, 10)).toEqual({ from: 1100, to: 1300 })
  })
})
