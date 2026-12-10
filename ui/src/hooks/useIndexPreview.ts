import { useEffect, useRef, useState } from 'react'
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  isProblem, newPreviewSession, ruleEditorApi, type ApiProblem, type PreviewRequestBody, type PreviewResponseBody,
} from '../api/ruleEditor'
import { buildPreviewRequest, PREVIEW_DEBOUNCE_MS, sampleSpec, type PreviewMode } from '../lib/previewRequest'

/**
 * `{key, value}` after `ms` without a change of `key`, or at once when `immediateToken` changes (picks, accepts, reorders,
 * deletes). `value` travels with its `key`: the pair is debounced together, so a key never meets another key's value.
 */
export function useDebouncedPair<T>(key: string, value: T, ms: number, immediateToken: number): { key: string; value: T } {
  const [out, setOut] = useState({ key, value })
  const token = useRef(immediateToken)
  useEffect(() => {
    if (immediateToken !== token.current) {
      token.current = immediateToken
      setOut({ key, value })
      return
    }
    const t = setTimeout(() => setOut({ key, value }), ms)
    return () => clearTimeout(t)
  // `value` is whatever `key` stood for when the key last changed: a new object with the same key must not restart the wait.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, ms, immediateToken])
  return out
}

/** `value` after `ms` without a change, or at once when `immediateToken` changes. */
export function useDebouncedKey(value: string, ms: number, immediateToken: number): string {
  return useDebouncedPair(value, value, ms, immediateToken).key
}

export interface IndexPreviewOptions {
  topic: string
  kind: string
  scope: string
  candidate: Partial<PreviewRequestBody>
  /** A canonical string of `candidate`: the cache key and the debounce input. */
  candidateKey: string
  mode: PreviewMode
  suggest?: PreviewRequestBody['suggest']
  immediateToken: number
  enabled: boolean
}

export interface IndexPreviewState {
  /** The last good preview for this topic/kind/scope (kept on screen when a newer one fails or is loading). */
  data: PreviewResponseBody | null
  /** `data` is not the answer for the current draft and mode. */
  stale: boolean
  /**
   * `data` answers exactly the current `candidateKey` and mode: false while a draft change is still in its debounce
   * (when `stale` can still be false, the previous key's answer being fresh) or its request is in flight.
   */
  current: boolean
  loading: boolean
  /**
   * The last failure other than 400 and 401/403: 503, network, a second 410, or a second 409 superseded (the first is
   * re-sent at once; a second one means another tab or client shares the session).
   */
  error: Error | null
  /** 400 on the current draft: rows are marked (`field`, `fieldMessage`), the preview stays dimmed. */
  invalid: ApiProblem | null
  /** 401/403: the editor goes read-only. */
  unauthorized: boolean
  /** Samples again for the current mode (drops its `sampleId`). */
  refreshSample(): void
  /** Sends the current draft again (after an `error`). */
  retry(): void
}

const isSuperseded = (e: unknown) => isProblem(e, 409) && e.reason === 'superseded'
const isUnauthorized = (e: unknown) => isProblem(e, 401) || isProblem(e, 403)
/** The server no longer accepts the sample id: expired/evicted (410), or bound to another topic or sample source (400). */
const isSampleGone = (e: unknown) => isProblem(e, 410) || (isProblem(e, 400) && e.field === 'sampleId')

/**
 * Spec 7.3: debounced (400 ms), latest wins (a newer key aborts the older fetch, and the session header lets the server
 * stop the older evaluation), one sample per topic and mode reused by `sampleId` (a 410, or a 400 on `sampleId`, drops it
 * and re-samples once), cached 5 min per (session, sample, draft).
 *
 * A 409 superseded that reaches the hook belongs to the live request (aborted ones are reverted by TanStack Query), e.g. when
 * an aborted request reached the server after its replacement: it is re-sent once at once.
 */
export function useIndexPreview(o: IndexPreviewOptions): IndexPreviewState {
  const qc = useQueryClient()
  const [session] = useState(newPreviewSession)
  // A sampleId is bound to its topic (and sample source, which follows from the topic): keyed by topic and spec.
  const [sampleIds, setSampleIds] = useState<Record<string, string>>({})
  const [generation, setGeneration] = useState(0)
  const spec = sampleSpec(o.mode)
  const sampleKey = `${o.topic}\u0000${spec}`
  const sampleId = o.mode.data === 'message' ? null : sampleIds[sampleKey] ?? null
  const draft = useDebouncedPair(o.candidateKey, o.candidate, PREVIEW_DEBOUNCE_MS, o.immediateToken)
  const scopeKey = `${o.topic}\u0000${o.kind}\u0000${o.scope}`
  const lastGood = useRef<{ scopeKey: string; data: PreviewResponseBody } | null>(null)
  const queryKey = (sample: string | null) =>
    ['index-preview', session, o.topic, o.kind, o.scope, sample ?? spec, generation, draft.key] as const

  const q = useQuery({
    queryKey: queryKey(sampleId),
    enabled: o.enabled,
    staleTime: 5 * 60_000,
    retry: (failures, e) => failures < 1 && isSuperseded(e),
    retryDelay: 0,
    placeholderData: keepPreviousData,
    queryFn: async ({ signal }) => {
      const run = (id: string | null) =>
        ruleEditorApi.preview(o.topic, buildPreviewRequest(draft.value, o.mode, id, o.suggest), { session, signal })
      let res: PreviewResponseBody
      try {
        res = await run(sampleId)
      } catch (e) {
        if (sampleId == null || !isSampleGone(e)) throw e
        res = await run(null)   // once: a second failure surfaces
      }
      // An aborted request's late answer is dropped by TanStack Query; its sample id must not leak into the state either.
      if (signal.aborted) return res
      if (o.mode.data !== 'message' && res.sampleId && res.sampleId !== sampleId) {
        // The key moves to the new sample id; it already holds this answer, so the draft isn't fetched twice.
        qc.setQueryData(queryKey(res.sampleId), res)
        const id = res.sampleId
        setSampleIds(m => ({ ...m, [sampleKey]: id }))
      }
      return res
    },
  })

  const fresh = q.isSuccess && !q.isPlaceholderData
  if (fresh && q.data) lastGood.current = { scopeKey, data: q.data }
  const err = q.error
  return {
    data: lastGood.current?.scopeKey === scopeKey ? lastGood.current.data : null,
    stale: !fresh,
    current: fresh && draft.key === o.candidateKey,
    loading: q.isFetching,
    error: err && !isProblem(err, 400) && !isUnauthorized(err) ? err : null,
    invalid: isProblem(err, 400) ? err : null,
    unauthorized: isUnauthorized(err),
    refreshSample: () => {
      setSampleIds(m => {
        const next = { ...m }
        delete next[sampleKey]
        return next
      })
      setGeneration(g => g + 1)
    },
    retry: () => { void q.refetch() },
  }
}
