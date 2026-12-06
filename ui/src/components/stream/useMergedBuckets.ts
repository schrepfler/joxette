import { useRef } from 'react'
import type { DensityBucket } from '../../api/streamTimeline'
import { mergeBuckets } from './streamView'

const EMPTY: DensityBucket[] = []

/**
 * `mergeBuckets` of several lanes, recomputed only when one of the input arrays changes identity
 * (they come from useStreamData's memoised merge), so the result keeps its identity across renders
 * and the canvas's identity-based dirty check holds.
 */
export function useMergedBuckets(lists: DensityBucket[][]): DensityBucket[] {
  const memo = useRef<{ inputs: DensityBucket[][]; result: DensityBucket[] }>({ inputs: [], result: EMPTY })
  const prev = memo.current
  if (prev.inputs.length !== lists.length || prev.inputs.some((l, i) => l !== lists[i])) {
    memo.current = { inputs: lists, result: lists.length === 0 ? EMPTY : mergeBuckets(lists) }
  }
  return memo.current.result
}
