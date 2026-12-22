import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { hashKey, keepPreviousData, useInfiniteQuery, useQueryClient, type InfiniteData } from '@tanstack/react-query'
import { cassettesApi, type SolBatchResult, type SolSequenceExample } from '../../api/client'
import { ApiProblem } from '../../api/problem'

export interface StreamPreviewInput {
  entityType: string
  query: string
  speed: number
  includeUnmatched: boolean
  from?: string
  to?: string
  messageTypes?: string[]
  enabled: boolean
}

export interface PreviewError { message: string; position: number | null; code: string | null }

export interface StreamPreviewState {
  /** Every loaded page's examples, in page order (the previous query's while a changed one loads). */
  rows: SolSequenceExample[]
  /** The last loaded page: its totals, model and sunburst cover all pages so far. */
  result: SolBatchResult | null
  /** The first page of what `result` ends: the same object while pages are appended, another one for a new or reloaded query. */
  firstPage: SolBatchResult | null
  /** The exact query text `result` and `rows` were computed for. */
  resultQuery: string | null
  /** The query text is in its debounce, or a first page (or a reset) is loading. Not set by `fetchMore`. */
  pending: boolean
  /** A next page is loading. */
  fetchingMore: boolean
  /** A first page (or a reset) failed: the rows shown are an older query's. */
  error: PreviewError | null
  /** The exact query text `error` came from. */
  errorQuery: string | null
  /** A next page failed: the rows loaded so far stay current, and `retryMore` asks for that page again. */
  moreError: PreviewError | null
  /** The query text the preview is keyed on (the text after its debounce). */
  debouncedQuery: string
  hasMore: boolean
  /** Loads the next page unless one is loading or there is none. */
  fetchMore(): void
  /** Asks for the failed next page again. */
  retryMore(): void
  /** Pages loaded for the current query (0 while a changed query's first page loads). */
  pagesLoaded: number
  /** Loads pages one after another until `min(pages, 20)` are loaded or the last page is reached. */
  restore(pages: number): Promise<void>
  /** Ends a running `restore` after the page in flight; another `restore` goes on from there. */
  stopRestore(): void
  /** Ctrl/Cmd-Enter: skip the debounce, or reload an unchanged query from page 1. */
  runNow(): void
}

export const PREVIEW_DEBOUNCE_MS = 300
export const RESTORE_MAX_PAGES = 20
const PREVIEW_GC_MS = 30 * 60_000

interface PreviewPage { query: string; result: SolBatchResult }
type PageParam = string | null

const isInvalidCursor = (e: unknown) => e instanceof ApiProblem && e.status === 400 && e.errorCode === 'ERR_INVALID_CURSOR'

export const toPreviewError = (e: unknown): PreviewError => e instanceof ApiProblem
  ? { message: e.message, position: e.position, code: e.errorCode }
  : { message: e instanceof Error ? e.message : String(e), position: null, code: null }

/**
 * Cursor-paged live SOL preview (`useInfiniteQuery`). The query text is debounced; speed, unmatched, window and types
 * change the key at once. A superseded or unmounted fetch is aborted, which cancels it on the server. A rejected cursor
 * (`400 ERR_INVALID_CURSOR`) on a next page or a refetch restarts the query at page 1; a first page carries no cursor,
 * so the restart can't loop.
 */
export function useStreamPreview(input: StreamPreviewInput): StreamPreviewState {
  const { entityType, query, speed, includeUnmatched, from, to, messageTypes, enabled } = input
  const queryClient = useQueryClient()

  const [debounced, setDebounced] = useState(query)
  useEffect(() => {
    if (query === debounced) return
    const t = setTimeout(() => setDebounced(query), PREVIEW_DEBOUNCE_MS)
    return () => clearTimeout(t)
  }, [query, debounced])

  const blank = query.trim() === ''
  const freshKey = ['sol-preview', entityType, {
    query: debounced, speed, includeUnmatched, from: from ?? null, to: to ?? null, messageTypes: messageTypes ?? null,
  }] as const
  // compared by value: a caller may pass an equal but new `messageTypes` array on every render
  const keyHash = hashKey(freshKey)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  const queryKey = useMemo(() => freshKey, [keyHash])

  const q = useInfiniteQuery<PreviewPage, Error, InfiniteData<PreviewPage, PageParam>, typeof queryKey, PageParam>({
    queryKey,
    queryFn: async ({ queryKey: [, type, k], pageParam, signal }) => {
      const result = await cassettesApi.solExamplesPage(type, {
        query: k.query,
        speed: k.speed,
        includeUnmatched: k.includeUnmatched,
        from: k.from ?? undefined,
        to: k.to ?? undefined,
        messageTypes: k.messageTypes ?? undefined,
        cursor: pageParam,
      }, signal)
      return { query: k.query, result }
    },
    initialPageParam: null,
    getNextPageParam: (p) => p.result.nextCursor ?? undefined,
    placeholderData: keepPreviousData,
    enabled: enabled && debounced.trim() !== '',
    gcTime: PREVIEW_GC_MS,
    // a preview is a snapshot: never stale while cached (gcTime evicts it), so remounting, switching back to a key,
    // focus or reconnect never reload its pages (that would refetch every cached page at once); Ctrl/Cmd-Enter
    // (resetQueries) is the explicit reload.
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: false,
  })

  // a rejected cursor came with a page that had one (next page or refetch), never a first load: reset to page 1 once
  const invalidCursor = q.isError && isInvalidCursor(q.error) && (q.isFetchNextPageError || q.isRefetchError)
  useEffect(() => {
    if (invalidCursor) void queryClient.resetQueries({ queryKey, exact: true })
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [invalidCursor, queryClient, keyHash])

  // the error stays (with its text) until a newer success or a blank query, as the editor marks it against its text;
  // a failed next page leaves the loaded rows current: it is a `moreError` until a retry (or another page) succeeds
  const [shownError, setShownError] = useState<{ error: PreviewError; query: string } | null>(null)
  const [moreError, setMoreError] = useState<{ error: PreviewError; keyHash: string } | null>(null)
  useEffect(() => {
    if (!q.isError || isInvalidCursor(q.error)) return
    if (q.isFetchNextPageError) setMoreError({ error: toPreviewError(q.error), keyHash })
    else setShownError({ error: toPreviewError(q.error), query: queryKey[2].query })
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [q.errorUpdatedAt, q.isError])
  useEffect(() => {
    if (q.isSuccess && !q.isPlaceholderData) {
      setShownError(null)
      setMoreError(null)
    }
  // `data` too: two successes within one clock tick share a `dataUpdatedAt`, an appended page never shares `data`
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [q.dataUpdatedAt, q.data, q.isPlaceholderData])
  useEffect(() => { if (blank) setShownError(null) }, [blank])

  // a failed new key has no data (placeholders only cover loading): keep showing the last data, as before the change
  const lastShown = useRef<InfiniteData<PreviewPage, PageParam> | undefined>(undefined)
  if (q.data) lastShown.current = q.data
  const own = q.data !== undefined && !q.isPlaceholderData
  const pages = (q.data ?? lastShown.current)?.pages ?? []
  const last = pages.length > 0 ? pages[pages.length - 1] : null
  const rows = useMemo(() => pages.flatMap((p) => p.result.examples), [pages])
  const hasMore = own && q.hasNextPage
  const pagesLoaded = own ? pages.length : 0

  const latest = useRef(q)
  latest.current = q
  // bumped on unmount, on a key change and by stopRestore: a running restore stops (its pending page is cancelled with the observer)
  const restoreToken = useRef(0)
  useEffect(() => () => { restoreToken.current++ }, [keyHash])

  const fetchMore = useCallback(() => {
    const cur = latest.current
    if (cur.isPlaceholderData || !cur.hasNextPage || cur.isFetching) return
    // two calls in one tick both pass the guard: the second joins the first fetch instead of aborting it
    void cur.fetchNextPage({ cancelRefetch: false })
  }, [])

  const restore = useCallback(async (n: number) => {
    const target = Math.min(Math.max(Math.trunc(n), 1), RESTORE_MAX_PAGES)
    const token = restoreToken.current
    let cur = latest.current
    // each round loads at most one page (or waits for the fetch in flight); the bound only guards against a stuck state
    for (let round = 0; round <= target + 1; round++) {
      if (restoreToken.current !== token || cur.isError) return
      const loaded = cur.isPlaceholderData ? 0 : cur.data?.pages.length ?? 0
      if (loaded >= target || (loaded > 0 && !cur.hasNextPage)) return
      cur = await cur.fetchNextPage({ cancelRefetch: false })
    }
  }, [])

  const stopRestore = useCallback(() => { restoreToken.current++ }, [])

  const keyRef = useRef(queryKey)
  keyRef.current = queryKey
  // A changed text skips its debounce; an unchanged one (already the key) is reloaded from page 1, as an explicit refresh.
  const runNow = useCallback(() => {
    if (query.trim() === '') return
    if (query !== debounced) {
      setDebounced(query)
      return
    }
    restoreToken.current++
    void queryClient.resetQueries({ queryKey: keyRef.current, exact: true })
  }, [query, debounced, queryClient])

  const inDebounce = !blank && query !== debounced
  const loadingFirst = q.isFetching && !q.isFetchingNextPage
  return {
    rows,
    result: last?.result ?? null,
    firstPage: pages[0]?.result ?? null,
    resultQuery: last?.query ?? null,
    pending: enabled && !blank && (inDebounce || loadingFirst || invalidCursor),
    fetchingMore: q.isFetchingNextPage,
    error: blank ? null : shownError?.error ?? null,
    errorQuery: blank ? null : shownError?.query ?? null,
    // only the current key's, and only while it is not being fetched again
    moreError: !blank && moreError?.keyHash === keyHash && !q.isFetching ? moreError.error : null,
    debouncedQuery: debounced,
    hasMore,
    fetchMore,
    // the failed page's cursor is still the next page param: fetching the next page asks for it again
    retryMore: fetchMore,
    pagesLoaded,
    restore,
    stopRestore,
    runNow,
  }
}
