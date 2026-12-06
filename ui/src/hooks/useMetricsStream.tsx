import { createContext, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { refetchErroredTelemetry } from '../lib/telemetryRecovery'
import { MAX_STREAM_SERIES, telemetryApi, type SeriesBucketEvent } from '../api/telemetry'
import { SeriesStreamRegistry } from '../lib/seriesStream'
import { useTelemetryStream } from './useTelemetryStream'

interface MetricsStreamContextValue {
  registry: SeriesStreamRegistry
  connected: boolean
  /** The keys actually sent on the connection (at most MAX_STREAM_SERIES). */
  streamedKeys: ReadonlySet<string>
}

const MetricsStreamContext = createContext<MetricsStreamContextValue | null>(null)

export const KEY_SET_DEBOUNCE_MS = 300

/**
 * One multiplexed SSE connection to /metrics/stream for every chart on the page. A key-set
 * change (chart added or removed, new step after a zoom, topic filter) reconnects with the
 * new set after a debounce; events pushed in between are refetched with GET by each chart.
 */
export function MetricsStreamProvider({ live, debounceMs = KEY_SET_DEBOUNCE_MS, children }:
  { live: boolean; debounceMs?: number; children: ReactNode }) {
  const qc = useQueryClient()
  const registryRef = useRef<SeriesStreamRegistry | null>(null)
  if (!registryRef.current) registryRef.current = new SeriesStreamRegistry()
  const registry = registryRef.current
  const [keys, setKeys] = useState<string[]>([])

  useEffect(() => {
    let timer: number | undefined
    const off = registry.onKeysChange(() => {
      window.clearTimeout(timer)
      timer = window.setTimeout(() => setKeys(registry.keys()), debounceMs)
    })
    setKeys(registry.keys())   // charts register in their own effects, which run before this one
    return () => {
      off()
      window.clearTimeout(timer)
    }
  }, [registry, debounceMs])

  const streamed = useMemo(() => keys.slice(0, MAX_STREAM_SERIES), [keys])
  const warned = useRef(false)
  useEffect(() => {
    if (keys.length > MAX_STREAM_SERIES && !warned.current) {
      warned.current = true
      console.warn(`Telemetry stream: ${keys.length} series requested, only the first ${MAX_STREAM_SERIES} are live`)
    }
  }, [keys])
  const streamedKeys = useMemo(() => new Set(streamed), [streamed])
  const url = live && streamed.length > 0 ? telemetryApi.metricsStreamUrl(streamed) : null

  // A new key set means a new connection: fetch what was pushed in between.
  const previousUrl = useRef<string | null>(null)
  useEffect(() => {
    if (previousUrl.current !== null && url !== null && previousUrl.current !== url) registry.refetchGaps()
    previousUrl.current = url
  }, [url, registry])

  const { connected } = useTelemetryStream(url, {
    onEvent: (name, data) => {
      if (name !== 'bucket') return
      try {
        registry.dispatch(JSON.parse(data) as SeriesBucketEvent)
      } catch {
        // malformed frame: skip it
      }
    },
    onReconnect: () => { registry.refetchGaps(); refetchErroredTelemetry(qc) },
  })

  const value = useMemo(() => ({ registry, connected, streamedKeys }), [registry, connected, streamedKeys])
  return <MetricsStreamContext.Provider value={value}>{children}</MetricsStreamContext.Provider>
}

export function useMetricsStreamContext(): MetricsStreamContextValue {
  const ctx = useContext(MetricsStreamContext)
  if (!ctx) throw new Error('useLiveSeries must be used inside <MetricsStreamProvider>')
  return ctx
}
