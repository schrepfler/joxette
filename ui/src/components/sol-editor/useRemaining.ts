import { useEffect, useState } from 'react'
import { hashKey } from '@tanstack/react-query'
import { cassettesApi } from '../../api/client'
import type { ParamValue } from './solParams'
import { PREVIEW_DEBOUNCE_MS } from './useStreamPreview'

/** The entities a count looks at. */
export const SCANNED_ENTITIES = 100

export interface RemainingScan {
  entityType: string
  /** The values tried in the editor. */
  params?: Record<string, ParamValue>
  speed: number
  from?: string
  to?: string
  messageTypes?: string[]
  /** The preview's scan order: the first entities are the ones on show. */
  sample?: number
}

export type Remaining = { remaining: number; scanned: number; hasMore: boolean } | 'loading' | 'failed' | null

/**
 * How many of the first 100 entities still have an event after `query`; null asks nothing. Debounced like the preview, and
 * a superseded or unmounted request is aborted, which cancels it on the server.
 */
export function useRemaining(scan: RemainingScan, query: string | null): Remaining {
  const { entityType, params, speed, from, to, messageTypes, sample } = scan
  const body = query === null ? null : {
    query, speed, from, to, messageTypes, sample, maxSequences: SCANNED_ENTITIES,
    params: params && Object.keys(params).length > 0 ? params : undefined,
  }
  const key = body && hashKey([entityType, body])
  const [answer, setAnswer] = useState<{ key: string; value: Remaining } | null>(null)
  useEffect(() => {
    if (!body || key === null) return
    const abort = new AbortController()
    const settle = (value: Remaining) => { if (!abort.signal.aborted) setAnswer({ key, value }) }
    const timer = setTimeout(() => {
      cassettesApi.solGroups(entityType, body, abort.signal).then(
        ({ remaining, scanned, hasMore }) => settle({ remaining, scanned, hasMore }),
        () => settle('failed'))
    }, PREVIEW_DEBOUNCE_MS)
    return () => {
      clearTimeout(timer)
      abort.abort()
    }
  // the key stands for the entity type and the body, which is a new object on every render
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key])
  if (key === null) return null
  return answer?.key === key ? answer.value : 'loading'
}
