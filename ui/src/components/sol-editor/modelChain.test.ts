import { describe, expect, it } from 'vitest'
import type { SolModelRow } from '../../api/client'
import { modelChain } from './modelChain'

const row = (over: Partial<SolModelRow>): SolModelRow => ({
  label: null, gap: false, count: 0, kind: 'tag', element: 0, sourceStart: null, sourceEnd: null,
  medianOriginalMs: null, p90OriginalMs: null, reached: 0, optional: false, ...over,
})
const prefix = (reached: number, count = 0) => row({ kind: 'prefix', element: null, optional: true, reached, count })
const suffix = (reached: number, count = 0) => row({ kind: 'suffix', element: null, optional: true, reached, count })
const tag = (label: string, reached: number) => row({ label, reached })
const gap = (reached: number, count: number, label: string | null = null) =>
  row({ kind: 'gap', gap: true, label, optional: true, reached, count })

const EXAMPLE = [prefix(500, 96), tag('A', 355), gap(355, 74), tag('B', 130), suffix(120, 108)]

describe('modelChain', () => {
  it('marksOnlyTheLargestDrop', () => {
    const steps = modelChain(EXAMPLE, 500, 120)
    expect(steps.map((s) => s.name)).toEqual(['All', 'Prefix', 'A', 'Unnamed', 'B', 'Suffix', 'Matched'])
    expect(steps.map((s) => s.kind)).toEqual(['all', 'prefix', 'tag', 'gap', 'tag', 'suffix', 'matched'])
    expect(steps.flatMap((s) => (s.reach ? [s.reach.percent] : []))).toEqual([100, 71, 26, 24])
    expect(steps.map((s) => s.drop)).toEqual([null, null, null, null, 45, null, null])
    expect(steps[4].reach).toEqual({ percent: 26, count: 130 })
    expect(steps[0].row).toBeNull()
    expect(steps[6].row).toBeNull()
  })

  it('zeroEventStepsShowTheirShareOfMatches', () => {
    const steps = modelChain(EXAMPLE, 500, 120)
    expect(steps[3]).toMatchObject({ reach: null, inMatches: 62 })
    expect(steps[1]).toMatchObject({ reach: null, inMatches: 80 })
    expect(steps[5]).toMatchObject({ reach: null, inMatches: 90 })
    expect(steps.filter((s) => s.reach !== null).every((s) => s.inMatches === null)).toBe(true)
  })

  it('nothingMatched', () => {
    const steps = modelChain([prefix(10), tag('A', 4), gap(4, 0), suffix(0)], 10, 0)
    expect(steps.every((s) => s.inMatches === null)).toBe(true)
    expect(steps.at(-1)?.reach).toEqual({ percent: 0, count: 0 })
  })

  it('noDropWhenNothingIsLost', () => {
    const steps = modelChain([tag('A', 10), tag('B', 10)], 10, 10)
    expect(steps.every((s) => s.drop === null)).toBe(true)
    expect(steps.every((s) => s.reach?.percent === 100)).toBe(true)
  })

  it('matchedCanBeTheLargestDrop', () => {
    const steps = modelChain([tag('A', 90)], 100, 10)
    expect(steps.map((s) => s.drop)).toEqual([null, null, 80])
  })

  it('aTieMarksTheEarlierStep', () => {
    const steps = modelChain([tag('A', 70), tag('B', 40)], 100, 40)
    expect(steps.map((s) => s.drop)).toEqual([null, 30, null, null])
  })

  it('leaves the drop out when the largest loss rounds to no points', () => {
    expect(modelChain([tag('A', 999)], 1000, 999).every((s) => s.drop === null)).toBe(true)
  })

  it('names an untagged gap Unnamed, a tagged gap by its tag', () => {
    const steps = modelChain([gap(1, 1), gap(1, 1, 'Wait')], 1, 1)
    expect(steps.map((s) => s.name)).toEqual(['All', 'Unnamed', 'Wait', 'Matched'])
  })

  it('shows the share of matches for a row without reached (an older server)', () => {
    const old = [tag('A', 0), gap(0, 3)].map((r) => ({ ...r, count: 3, reached: undefined as unknown as number }))
    const steps = modelChain(old, 10, 4)
    expect(steps[1]).toMatchObject({ reach: null, inMatches: 75 })
    expect(steps[2]).toMatchObject({ reach: null, inMatches: 75 })
    expect(JSON.stringify(steps)).not.toContain('"percent":null')
  })

  it('never divides by zero', () => {
    const steps = modelChain([tag('A', 0)], 0, 0)
    expect(steps.map((s) => s.reach?.percent)).toEqual([0, 0, 0])
  })
})
