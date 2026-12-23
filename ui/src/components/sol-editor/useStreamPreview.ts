import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { hashKey, keepPreviousData, useInfiniteQuery, useQueryClient, type InfiniteData } from '@tanstack/react-query'
import { cassettesApi, type SolBatchResult, type SolSequenceExample } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import type { ParamValue, SolParam } from './solParams'

export interface StreamPreviewInput {
  entityType: string
  query: string
  speed: number
  includeUnmatched: boolean
  from?: string
  to?: string
  messageTypes?: string[]
  /** The scan order, see `SolExamplesPageBody.sample`. */
  sample?: number
  /** Values for the query's parameters; only those that differ from the defaults. */
  params?: Record<string, ParamValue>
  enabled: boolean
  /** A value can't be read: the text and values wait, and the preview stays on the last ones asked with. */
  hold?: boolean
  /** A text that isn't worth a request: nothing is asked while the preview is keyed on it. */
  unasked?: string
}

export interface PreviewError {
  message: string
  position: number | null
  code: string | null
  /** On ERR_SOL_PARAM: the parameters the query declares. */
  params?: SolParam[]
}

export interface StreamPreviewState {
  /** Every loaded page's examples, in page order (the previous query's while a changed one loads). */
  rows: SolSequenceExample[]
  /** The last loaded page: its totals, model and sunburst cover all pages so far. */
  result: SolBatchResult | null
  /** The first page of what `result` ends: the same object while pages are appended, another one for a new or reloaded query. */
  firstPage: SolBatchResult | null
  /** The exact query text `result` and `rows` were computed for. */
  resultQuery: string | null
  /** The query text or a value is in its debounce, or a first page (or a reset) is loading. Not set by `fetchMore`. */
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
  /** The values the preview is keyed on. */
  debouncedParams: Record<string, ParamValue>
  /** Identifies that text with those values. */
  requestKey: string
  /** The text or the values differ from what the preview is keyed on: in their debounce, or on hold. */
  newer: boolean
  /** The parameters the query declares, from the last answer or parameter problem; none for a blank query. */
  params: SolParam[]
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
type Values = Record<string, ParamValue>
const NO_VALUES: Values = {}
const NO_PARAMS: SolParam[] = []
const keyOf = (query: string, params: Values) => hashKey([query, params])

const isInvalidCursor = (e: unknown) => e instanceof ApiProblem && e.status === 400 && e.errorCode === 'ERR_INVALID_CURSOR'

const isParamProblem = (e: unknown): e is ApiProblem & { body: { params: SolParam[] } } =>
  e instanceof ApiProblem && e.errorCode === 'ERR_SOL_PARAM' && Array.isArray(e.body?.params)

export const toPreviewError = (e: unknown): PreviewError => e instanceof ApiProblem
  ? { message: e.message, position: e.position, code: e.errorCode, ...(isParamProblem(e) && { params: e.body.params }) }
  : { message: e instanceof Error ? e.message : String(e), position: null, code: null }

/**
 * Cursor-paged live SOL preview (`useInfiniteQuery`). The query text and the parameter values share one debounce; speed,
 * unmatched, window, types and scan order change the key at once. A superseded or unmounted fetch is aborted, which cancels it on the server. A rejected cursor
 * (`400 ERR_INVALID_CURSOR`) on a next page or a refetch restarts the query at page 1; a first page carries no cursor,
 * so the restart can't loop.
 */
export function useStreamPreview(input: StreamPreviewInput): StreamPreviewState {
  const { entityType, query, speed, includeUnmatched, from, to, messageTypes, sample, params = NO_VALUES, enabled, hold = false, unasked } = input
  const queryClient = useQueryClient()

  const wantedKey = keyOf(query, params)
  const [asked, setAsked] = useState({ query, params })
  const requestKey = keyOf(asked.query, asked.params)
  const newer = wantedKey !== requestKey
  useEffect(() => {
    if (!newer || hold) return
    const t = setTimeout(() => setAsked({ query, params }), PREVIEW_DEBOUNCE_MS)
    return () => clearTimeout(t)
  // the keys stand for `query` and `params`: a caller may pass equal values in a new object on every render
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [wantedKey, requestKey, hold])

  const blank = query.trim() === ''
  const freshKey = ['sol-preview', entityType, {
    query: asked.query, params: asked.params, speed, includeUnmatched,
    from: from ?? null, to: to ?? null, messageTypes: messageTypes ?? null, sample: sample ?? null,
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
        params: Object.keys(k.params).length > 0 ? k.params : undefined,
        speed: k.speed,
        includeUnmatched: k.includeUnmatched,
        from: k.from ?? undefined,
        to: k.to ?? undefined,
        messageTypes: k.messageTypes ?? undefined,
        sample: k.sample ?? undefined,
        cursor: pageParam,
      }, signal)
      return { query: k.query, result }
    },
    initialPageParam: null,
    getNextPageParam: (p) => p.result.nextCursor ?? undefined,
    placeholderData: keepPreviousData,
    enabled: enabled && asked.query.trim() !== '' && asked.query !== unasked,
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
  const [shownError, setShownError] = useState<{ error: PreviewError; query: string; requestKey: string } | null>(null)
  const [moreError, setMoreError] = useState<{ error: PreviewError; keyHash: string } | null>(null)
  useEffect(() => {
    if (!q.isError || isInvalidCursor(q.error)) return
    if (q.isFetchNextPageError) setMoreError({ error: toPreviewError(q.error), keyHash })
    else setShownError({ error: toPreviewError(q.error), query: queryKey[2].query, requestKey })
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

  // a parameter problem is about exactly its text and values, unlike a position in the text
  const error = blank || (shownError?.error.code === 'ERR_SOL_PARAM' && shownError.requestKey !== wantedKey) ? null : shownError

  // a failed new key has no data (placeholders only cover loading): keep showing the last data, as before the change
  const lastShown = useRef<InfiniteData<PreviewPage, PageParam> | undefined>(undefined)
  if (q.data) lastShown.current = q.data
  const own = q.data !== undefined && !q.isPlaceholderData
  const pages = (q.data ?? lastShown.current)?.pages ?? []
  const last = pages.length > 0 ? pages[pages.length - 1] : null
  const lastParams = useRef(NO_PARAMS)
  if (isParamProblem(q.error)) lastParams.current = q.error.body.params
  else if (own) lastParams.current = pages[0].result.params ?? NO_PARAMS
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
    if (query.trim() === '' || hold) return
    if (newer) {
      setAsked({ query, params })
      return
    }
    restoreToken.current++
    void queryClient.resetQueries({ queryKey: keyRef.current, exact: true })
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [wantedKey, requestKey, hold, queryClient])

  const inDebounce = newer && !hold
  const loadingFirst = q.isFetching && !q.isFetchingNextPage
  return {
    rows,
    result: last?.result ?? null,
    firstPage: pages[0]?.result ?? null,
    resultQuery: last?.query ?? null,
    pending: enabled && !blank && (inDebounce || loadingFirst || invalidCursor),
    fetchingMore: q.isFetchingNextPage,
    error: error?.error ?? null,
    errorQuery: error?.query ?? null,
    // only the current key's, and only while it is not being fetched again
    moreError: !blank && moreError?.keyHash === keyHash && !q.isFetching ? moreError.error : null,
    debouncedQuery: asked.query,
    debouncedParams: asked.params,
    requestKey,
    newer,
    params: blank ? NO_PARAMS : lastParams.current,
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
