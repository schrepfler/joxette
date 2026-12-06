// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { renderHook } from '@testing-library/react'
import type { DensityBucket } from '../../api/streamTimeline'
import { useMergedBuckets } from './useMergedBuckets'

describe('useMergedBuckets', () => {
  const a: DensityBucket[] = [{ t: 2000, count: 1, byColour: {} }]
  const b: DensityBucket[] = [{ t: 1000, count: 2, byColour: {} }, { t: 2000, count: 3, byColour: {} }]
  it('merges overflow lanes into one sorted, summed series and keeps its identity while the inputs do', () => {
    const { result, rerender } = renderHook((lists: DensityBucket[][]) => useMergedBuckets(lists), { initialProps: [a, b] })
    const first = result.current
    expect(first.map(x => [x.t, x.count])).toEqual([[1000, 2], [2000, 4]])
    rerender([a, b])                 // a new outer array, same inputs (every render builds one)
    expect(result.current).toBe(first)
    const c: DensityBucket[] = [{ t: 3000, count: 1, byColour: {} }]
    rerender([a, b, c])
    expect(result.current).not.toBe(first)
    expect(result.current.map(x => x.t)).toEqual([1000, 2000, 3000])
  })
  it('gives one stable empty array with no inputs', () => {
    const { result, rerender } = renderHook((lists: DensityBucket[][]) => useMergedBuckets(lists), { initialProps: [] as DensityBucket[][] })
    const first = result.current
    rerender([])
    expect(result.current).toBe(first)
    expect(first).toEqual([])
  })
})
