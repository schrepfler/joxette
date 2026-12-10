import { useEffect, useRef, useState } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import {
  isProblem, newPreviewSession, ruleEditorApi, type ApiProblem, type PreviewRequestBody, type PreviewResponseBody,
} from '../api/ruleEditor'
import { buildPreviewRequest, PREVIEW_DEBOUNCE_MS, sampleSpec, type PreviewMode } from '../lib/previewRequest'

/** `value` after `ms` without a change, or at once when `immediateToken` changes (picks, accepts, reorders, deletes). */
export function useDebouncedKey(value: string, ms: number, immediateToken: number): string {
  const [out, setOut] = useState(value)
  const token = useRef(immediateToken)
  useEffect(() => {
    if (immediateToken !== token.current) {
      token.current = immediateToken
      setOut(value)
      return
    }
    const t = setTimeout(() => setOut(value), ms)
    return () => clearTimeout(t)
  }, [value, ms, immediateToken])
  return out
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
  loading: boolean
  /** The last failure other than 400, 401/403 and 409 superseded (503, a second 410, network). */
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

/**
 * Spec 7.3: debounced (400 ms), latest wins (a newer key aborts the older fetch, and the session header lets the server
 * stop the older evaluation, which answers 409 superseded and is ignored), one sample per topic and mode reused by
 * `sampleId` (a 410 drops it and re-samples once), cached 5 min per draft.
 */
export function useIndexPreview(o: IndexPreviewOptions): IndexPreviewState {
  const [session] = useState(newPreviewSession)
  const sampleIds = useRef(new Map<string, string>())
  const candidates = useRef(new Map<string, Partial<PreviewRequestBody>>())
  candidates.current.set(o.candidateKey, o.candidate)
  const [generation, setGeneration] = useState(0)
  const spec = sampleSpec(o.mode)
  // A sampleId is bound to its topic (and sample source, which follows from the topic): never reuse it across topics.
  const sampleKey = `${o.topic}\u0000${spec}`
  const key = useDebouncedKey(o.candidateKey, PREVIEW_DEBOUNCE_MS, o.immediateToken)
  // Only the typed and the debounced draft can still be fetched: drop the keystrokes in between.
  for (const k of candidates.current.keys()) if (k !== o.candidateKey && k !== key) candidates.current.delete(k)
  const scopeKey = `${o.topic}\u0000${o.kind}\u0000${o.scope}`
  const lastGood = useRef<{ scopeKey: string; data: PreviewResponseBody } | null>(null)

  const q = useQuery({
    queryKey: ['index-preview', o.topic, o.kind, o.scope, spec, generation, key],
    enabled: o.enabled,
    staleTime: 5 * 60_000,
    retry: false,
    placeholderData: keepPreviousData,
    queryFn: async ({ signal }) => {
      const candidate = candidates.current.get(key) ?? o.candidate
      const run = (sampleId: string | null) =>
        ruleEditorApi.preview(o.topic, buildPreviewRequest(candidate, o.mode, sampleId, o.suggest), { session, signal })
      const known = o.mode.data === 'message' ? null : sampleIds.current.get(sampleKey) ?? null
      let res: PreviewResponseBody
      try {
        res = await run(known)
      } catch (e) {
        if (known == null || !isProblem(e, 410)) throw e
        sampleIds.current.delete(sampleKey)
        res = await run(null)   // once: a second 410 surfaces as an error
      }
      if (res.sampleId) sampleIds.current.set(sampleKey, res.sampleId)
      return res
    },
  })

  const fresh = q.isSuccess && !q.isPlaceholderData
  if (fresh && q.data) lastGood.current = { scopeKey, data: q.data }
  const err = q.error
  return {
    data: lastGood.current?.scopeKey === scopeKey ? lastGood.current.data : null,
    stale: !fresh,
    loading: q.isFetching,
    error: err && !isSuperseded(err) && !isProblem(err, 400) && !isUnauthorized(err) ? err : null,
    invalid: isProblem(err, 400) ? err : null,
    unauthorized: isUnauthorized(err),
    refreshSample: () => {
      sampleIds.current.delete(sampleKey)
      setGeneration(g => g + 1)
    },
    retry: () => { void q.refetch() },
  }
}
