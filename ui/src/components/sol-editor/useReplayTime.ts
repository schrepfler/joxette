import { useEffect, useState } from 'react'
import { hashKey } from '@tanstack/react-query'
import { cassettesApi } from '../../api/client'
import { SCANNED_ENTITIES, type RemainingScan } from './useRemaining'
import { PREVIEW_DEBOUNCE_MS } from './useStreamPreview'

export type ReplayTime = { before: number; after: number; scanned: number } | 'loading' | 'failed' | null

/**
 * How long the first 100 entities take to replay with `query` and with `candidate`, the query an edit would make; a null
 * candidate asks nothing. Debounced, and cancelled on the server when superseded.
 */
export function useReplayTime(scan: RemainingScan | undefined, query: string, candidate: string | null): ReplayTime {
  const key = scan && candidate !== null ? hashKey([scan, query, candidate]) : null
  const [answer, setAnswer] = useState<{ key: string; value: ReplayTime } | null>(null)
  useEffect(() => {
    if (!scan || candidate === null || key === null) return
    const abort = new AbortController()
    const settle = (value: ReplayTime) => { if (!abort.signal.aborted) setAnswer({ key, value }) }
    const { entityType, params, ...rest } = scan
    const ask = (q: string) => cassettesApi.solExamples(entityType, q, {
      ...rest, params: params && Object.keys(params).length > 0 ? params : undefined,
      maxSequences: SCANNED_ENTITIES, exampleLimit: 0, signal: abort.signal,
    })
    const timer = setTimeout(() => {
      Promise.all([ask(query), ask(candidate)]).then(
        ([a, b]) => settle({ before: a.replayedTotalMs, after: b.replayedTotalMs, scanned: b.totalSequences }),
        () => settle('failed'))
    }, PREVIEW_DEBOUNCE_MS)
    return () => {
      clearTimeout(timer)
      abort.abort()
    }
  // the key stands for the scan, a new object on every render, and both texts
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key])
  if (key === null) return null
  return answer?.key === key ? answer.value : 'loading'
}
