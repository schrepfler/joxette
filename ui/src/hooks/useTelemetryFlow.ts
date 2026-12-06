import { useCallback, useEffect, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { telemetryApi, type FlowGraph } from '../api/telemetry'
import type { ResolvedWindow } from '../stores/timeWindow'
import { refetchErroredTelemetry } from '../lib/telemetryRecovery'
import { useTelemetryStream } from './useTelemetryStream'

/** The server rejects a flow window longer than this with a 400. */
export const MAX_FLOW_WINDOW_MS = 24 * 60 * 60 * 1000
/** The live stream shows the last minute; a gap refetch asks for the same. */
const LIVE_WINDOW_MS = 60_000

export interface TelemetryFlow {
  graph: FlowGraph | null
  live: boolean
  connected: boolean
  error: Error | null
  /** Past window longer than 24 h: only its last 24 h was requested. */
  capped: boolean
  /** The range the graph covers when not live (epoch ms). */
  range: { from: number; to: number }
}

/** The range actually requested for a past window: its last 24 h at most. */
export function flowRange(win: { from: number; to: number }): { from: number; to: number; capped: boolean } {
  const from = Math.max(win.from, win.to - MAX_FLOW_WINDOW_MS)
  return { from, to: win.to, capped: from > win.from }
}

/** Live: the last minute from /flow/stream. Past window: aggregated rates from GET /flow. */
export function useTelemetryFlow(win: ResolvedWindow): TelemetryFlow {
  const qc = useQueryClient()
  const [liveGraph, setLiveGraph] = useState<FlowGraph | null>(null)
  const [liveError, setLiveError] = useState<Error | null>(null)
  // Bumped by every stream graph so a slower gap GET never overwrites a newer push.
  const streamSeq = useRef(0)
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])

  const fillGap = useCallback(() => {
    const seq = streamSeq.current
    const now = Date.now()
    telemetryApi.flow(now - LIVE_WINDOW_MS, now).then(
      g => {
        if (mounted.current && streamSeq.current === seq) { setLiveGraph(g); setLiveError(null) }
      },
      (e: unknown) => {
        if (mounted.current) setLiveError(e instanceof Error ? e : new Error(String(e)))
      },
    )
  }, [])

  const stream = useTelemetryStream(win.live ? telemetryApi.flowStreamUrl() : null, {
    onEvent: (name, data) => {
      if (name !== 'flow') return
      streamSeq.current += 1
      setLiveGraph(JSON.parse(data) as FlowGraph)
      setLiveError(null)
    },
    onReconnect: () => { fillGap(); refetchErroredTelemetry(qc) },
  })

  const range = flowRange(win)
  const past = useQuery({
    queryKey: ['telemetry', 'flow', win.live ? 'live' : range.from, win.live ? 'live' : range.to],
    queryFn: () => telemetryApi.flow(range.from, range.to),
    enabled: !win.live,
    staleTime: Infinity,
    retry: false,
  })

  return win.live
    ? { graph: liveGraph, live: true, connected: stream.connected, error: liveError, capped: false, range: { from: win.from, to: win.to } }
    : {
        graph: past.data ?? null, live: false, connected: false,
        error: (past.error as Error | null) ?? null,
        capped: range.capped, range: { from: range.from, to: range.to },
      }
}
