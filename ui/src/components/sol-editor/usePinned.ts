import { useMemo, useRef } from 'react'
import { hashKey, useQuery } from '@tanstack/react-query'
import { cassettesApi, type SolBatchResult, type SolSequenceExample } from '../../api/client'
import type { RemainingScan } from './useRemaining'
import type { StreamPreviewState } from './useStreamPreview'

/** What the editor shows: the preview with the pinned entities' rows first. */
export interface ShownPreview {
  result: SolBatchResult | null
  resultQuery: string | null
  /** The same while pages are only appended: rows and segments keep their indices. */
  base: unknown
}

/**
 * The preview with `ids`' rows on top, matched or not. Rows it hasn't loaded are asked for with the text and values the
 * preview is keyed on; until they are there (or fail) the earlier rows stay, since a mix of two queries' rows would show
 * one's steps under the other's names. A pinned row the preview has not loaded is on none of its paths.
 */
export function usePinned(preview: StreamPreviewState, scan: RemainingScan, ids: string[]): ShownPreview {
  const { entityType, params, speed, from, to, messageTypes } = scan
  const loaded = useMemo(() => new Map(preview.rows.map((ex) => [ex.entityId, ex])), [preview.rows])
  const current = preview.pagesLoaded > 0
  const missing = ids.some((id) => !loaded.has(id))
  const body = {
    from, to, messageTypes, speed, entityIds: ids, params: params && Object.keys(params).length > 0 ? params : undefined,
  }
  const queryKey = ['sol-pinned', entityType, hashKey([preview.debouncedQuery, body])]
  const q = useQuery({
    queryKey,
    queryFn: ({ signal }) => cassettesApi.solExamples(entityType, preview.debouncedQuery, { ...body, signal }),
    enabled: current && missing,
    // a snapshot, like the preview's pages; a failure leaves the rows that are loaded
    staleTime: Infinity, gcTime: 30 * 60_000, retry: false, refetchOnWindowFocus: false, refetchOnReconnect: false,
  })
  const pinned = q.data?.examples
  const result = useMemo(() => {
    if (!preview.result) return null
    const extra = new Map(pinned?.map((ex) => [ex.entityId, ex]))
    const top = ids.flatMap((id): SolSequenceExample[] => {
      const own = loaded.get(id)
      if (own) return [own]
      const ex = extra.get(id)
      // its nodes are numbered in the tree of its own answer
      return ex ? [{ ...ex, pathNodes: [], recordedPathNodes: [] }] : []
    })
    const onTop = new Set(top.map((ex) => ex.entityId))
    return { ...preview.result, examples: [...top, ...preview.rows.filter((ex) => !onTop.has(ex.entityId))] }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [preview.result, preview.rows, pinned, ids.join('\n')])

  const top = ids.filter((id) => loaded.has(id) || pinned?.some((ex) => ex.entityId === id)).join('\n')
  const base = useMemo(() => ({}), [preview.firstPage, top]) // eslint-disable-line react-hooks/exhaustive-deps
  const held = useRef<ShownPreview>({ result: null, resultQuery: null, base: null })
  if (ids.length === 0 || (current && (!missing || !q.isPending))) held.current = { result, resultQuery: preview.resultQuery, base }
  return held.current
}
