import { useEffect, useRef, useState } from 'react'
import { markTelemetryAvailable, markTelemetryUnavailable } from '../stores/telemetryStatus'

export const STREAM_EVENTS = ['bucket', 'flow', 'unavailable', 'available'] as const
export type StreamEventName = (typeof STREAM_EVENTS)[number]

export interface StreamHandlers {
  onEvent: (name: StreamEventName, data: string) => void
  /** After a reconnect or an `available` event: refetch the gap with the GET endpoint. */
  onReconnect?: () => void
}

const EVENT_SOURCE_CLOSED = 2
export const RECONNECT_BASE_MS = 1000
export const RECONNECT_MAX_MS = 30_000

function detailOf(data: string): string {
  try {
    const parsed = JSON.parse(data) as { detail?: string }
    return parsed.detail || 'Telemetry unavailable'
  } catch {
    return data || 'Telemetry unavailable'
  }
}

/**
 * One telemetry SSE stream. The browser reconnects by itself while the EventSource is
 * CONNECTING; if it gives up (readyState CLOSED) we reopen it with capped exponential backoff
 * (1 s, 2 s, 4 s ... 30 s, reset on open). Never relies on Last-Event-ID.
 *
 * Only an `available` event clears the unavailable status: the server sends `unavailable` once
 * per outage, so a `bucket` for another series must not hide the banner.
 */
export function useTelemetryStream(url: string | null, handlers: StreamHandlers): { connected: boolean } {
  const [connected, setConnected] = useState(false)
  const ref = useRef(handlers)
  ref.current = handlers
  const timerRef = useRef<number | undefined>(undefined)

  useEffect(() => {
    if (!url) {
      setConnected(false)
      return
    }
    let opened = false
    let attempt = 0
    let disposed = false
    let detach: () => void = () => {}

    const connect = () => {
      const es = new EventSource(url)
      es.onopen = () => {
        attempt = 0
        setConnected(true)
        if (opened) ref.current.onReconnect?.()
        opened = true
      }
      const listeners = STREAM_EVENTS.map(name => {
        const listener = (e: MessageEvent) => {
          const data = String(e.data)
          if (name === 'unavailable') markTelemetryUnavailable(detailOf(data))
          else if (name === 'available') markTelemetryAvailable()
          ref.current.onEvent(name, data)
          if (name === 'available') ref.current.onReconnect?.()
        }
        es.addEventListener(name, listener as EventListener)
        return [name, listener] as const
      })
      detach = () => {
        listeners.forEach(([name, listener]) => es.removeEventListener(name, listener as EventListener))
        es.onopen = null
        es.onerror = null
        es.close()
      }
      es.onerror = () => {
        setConnected(false)
        if (es.readyState === EVENT_SOURCE_CLOSED && !disposed) {
          detach()
          const delay = Math.min(RECONNECT_BASE_MS * 2 ** attempt, RECONNECT_MAX_MS)
          attempt += 1
          window.clearTimeout(timerRef.current)
          timerRef.current = window.setTimeout(connect, delay)
        }
      }
    }
    connect()

    return () => {
      disposed = true
      window.clearTimeout(timerRef.current)
      detach()
    }
  }, [url])

  return { connected }
}
