import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { hashKey, useQuery, useQueryClient } from '@tanstack/react-query'
import { cassettesApi, type SolGroupsResult } from '../../api/client'
import { toPreviewError, type PreviewError } from './useStreamPreview'

export const GROUPS_STEP = 500
export const GROUPS_MAX = 5000
const GROUPS_GC_MS = 30 * 60_000

export interface SolGroupsInput {
  entityType: string
  /** The text after the preview's debounce. */
  query: string
  speed: number
  from?: string
  to?: string
  messageTypes?: string[]
  /** Absent = the server's default. */
  groupBy?: string
  measure?: string
  enabled: boolean
}

export interface SolGroupsState {
  /** The last good answer: it stays while another loads and after a failure. */
  result: SolGroupsResult | null
  loading: boolean
  /** Why the current request failed. */
  error: PreviewError | null
  /** `result` is from before a reload, or answers another request apart from how many sequences it scans. */
  stale: boolean
  /** More can be scanned after `result`; stays true while that loads. */
  canScanMore: boolean
  scanMore(): void
  /** Sends the current request again. */
  retry(): void
  /** Drops every cached answer, whatever its group, measure or extent; the current one loads again once enabled. */
  reload(): void
}

/**
 * The Table tab's groups over the first 500 sequences, 500 more per `scanMore`. Another query, speed, window, types or
 * entity type goes back to 500; another group or measure keeps the extent, since the server answers it from the scans
 * it has. A superseded, unmounted or disabled request is aborted, which cancels it on the server.
 */
export function useSolGroups(input: SolGroupsInput): SolGroupsState {
  const { entityType, query, speed, from, to, messageTypes, groupBy, measure, enabled } = input
  const queryClient = useQueryClient()

  const scan = { query, speed, from: from ?? null, to: to ?? null, messageTypes: messageTypes ?? null }
  const scanHash = hashKey([entityType, scan])
  const [extent, setExtent] = useState({ scanHash, n: GROUPS_STEP })
  // reset during render, so no request goes out with another scan's extent
  if (extent.scanHash !== scanHash) setExtent({ scanHash, n: GROUPS_STEP })
  const maxSequences = extent.scanHash === scanHash ? extent.n : GROUPS_STEP

  const freshKey = ['sol-groups', entityType, { ...scan, groupBy: groupBy ?? null, measure: measure ?? null, maxSequences }] as const
  const keyHash = hashKey(freshKey)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  const queryKey = useMemo(() => freshKey, [keyHash])
  const active = enabled && query.trim() !== ''

  const q = useQuery({
    queryKey,
    queryFn: ({ queryKey: [, type, k], signal }) => cassettesApi.solGroups(type, {
      query: k.query,
      speed: k.speed,
      from: k.from ?? undefined,
      to: k.to ?? undefined,
      messageTypes: k.messageTypes ?? undefined,
      maxSequences: k.maxSequences,
      groupBy: k.groupBy ?? undefined,
      measure: k.measure ?? undefined,
    }, signal),
    enabled: active,
    gcTime: GROUPS_GC_MS,
    // a snapshot, like the preview's pages
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: false,
  })

  // disabling a query leaves its request running: leaving the tab stops the scan
  useEffect(() => {
    if (!active) void queryClient.cancelQueries({ queryKey, exact: true })
  }, [active, queryClient, queryKey])

  // kept here: TanStack drops placeholder data once the new key has failed
  const [reloads, setReloads] = useState(0)
  const answerHash = hashKey([scanHash, groupBy ?? null, measure ?? null, reloads])
  const shown = useRef<{ entityType: string; answerHash: string; result: SolGroupsResult } | null>(null)
  if (q.data) shown.current = { entityType, answerHash, result: q.data }
  const last = shown.current?.entityType === entityType ? shown.current : null
  const result = last?.result ?? null
  const stale = last !== null && last.answerHash !== answerHash

  const loading = active && q.isFetching
  const error = active && q.isError && !loading ? toPreviewError(q.error) : null
  const canScanMore = result !== null && !stale && error === null && result.hasMore && (maxSequences < GROUPS_MAX || loading)

  const scanMore = () => {
    if (!canScanMore || loading) return
    setExtent({ scanHash, n: Math.min(maxSequences + GROUPS_STEP, GROUPS_MAX) })
  }
  const { refetch } = q
  const retry = useCallback(() => { void refetch() }, [refetch])
  const reload = useCallback(() => {
    // with the reset, so `result` counts as old until a new answer is there, also when that fails
    setReloads((n) => n + 1)
    void queryClient.resetQueries({ queryKey: ['sol-groups'] })
  }, [queryClient])
  return { result, loading, error, stale, canScanMore, scanMore, retry, reload }
}
