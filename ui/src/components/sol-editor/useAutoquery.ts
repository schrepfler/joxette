import { useCallback, useEffect, useRef, useState } from 'react'
import { cassettesApi, type SolBatchResult } from '../../api/client'
import { ApiProblem } from '../../api/problem'

export interface AutoqueryInput {
  entityType: string
  query: string
  maxSequences: number
  exampleLimit: number
  speed: number
  messageTypes?: string[]
  from?: string
  to?: string
}

export interface AutoqueryState {
  /** Last good result. */
  result: SolBatchResult | null
  /** The exact query text `result` was computed for. */
  resultQuery: string | null
  /** A run is scheduled or in flight. */
  pending: boolean
  error: { message: string; position: number | null; code: string | null } | null
  /** The exact query text `error` came from. */
  errorQuery: string | null
  /** Ctrl/Cmd-Enter: skip the debounce. */
  runNow(): void
}

export const AUTOQUERY_DEBOUNCE_MS = 300

/** Debounced, abortable live SOL preview. The hook owns cancellation, so no React Query. */
export function useAutoquery(input: AutoqueryInput): AutoqueryState {
  const [result, setResult] = useState<SolBatchResult | null>(null)
  const [resultQuery, setResultQuery] = useState<string | null>(null)
  const [pending, setPending] = useState(false)
  const [error, setError] = useState<AutoqueryState['error']>(null)
  const [errorQuery, setErrorQuery] = useState<string | null>(null)

  const inputRef = useRef(input)
  inputRef.current = input
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null)
  const controller = useRef<AbortController | null>(null)

  const cancel = useCallback(() => {
    if (timer.current !== null) clearTimeout(timer.current)
    timer.current = null
    controller.current?.abort()
    controller.current = null
  }, [])

  const run = useCallback(async () => {
    timer.current = null
    const cur = inputRef.current
    controller.current?.abort()
    const ctl = new AbortController()
    controller.current = ctl
    try {
      const res = await cassettesApi.solExamples(cur.entityType, cur.query, {
        from: cur.from,
        to: cur.to,
        maxSequences: cur.maxSequences,
        exampleLimit: cur.exampleLimit,
        speed: cur.speed,
        messageTypes: cur.messageTypes,
        signal: ctl.signal,
      })
      if (ctl.signal.aborted) return
      setResult(res)
      setResultQuery(cur.query)
      setError(null)
    } catch (e) {
      if (ctl.signal.aborted) return
      if ((e as { name?: string } | null)?.name === 'AbortError') {
        if (controller.current === ctl) { controller.current = null; setPending(false) }
        return
      }
      setErrorQuery(cur.query)
      setError(e instanceof ApiProblem
        ? { message: e.message, position: e.position, code: e.errorCode }
        : { message: e instanceof Error ? e.message : String(e), position: null, code: null })
    }
    if (controller.current === ctl) {
      controller.current = null
      setPending(false)
    }
  }, [])

  const key = JSON.stringify([
    input.entityType, input.query, input.maxSequences, input.exampleLimit, input.speed,
    input.messageTypes ?? null, input.from ?? null, input.to ?? null,
  ])

  useEffect(() => {
    if (inputRef.current.query.trim() === '') {
      setPending(false)
      setError(null)
      return
    }
    setPending(true)
    timer.current = setTimeout(() => { void run() }, AUTOQUERY_DEBOUNCE_MS)
    return cancel
  }, [key, run, cancel])

  const runNow = useCallback(() => {
    if (inputRef.current.query.trim() === '') return
    if (timer.current !== null) clearTimeout(timer.current)
    setPending(true)
    void run()
  }, [run])

  return { result, resultQuery, pending, error, errorQuery, runNow }
}
