import { useEffect, useRef, useState } from 'react'
import { markTelemetryAvailable, markTelemetryUnavailable } from '../stores/telemetryStatus'

export const STREAM_EVENTS = ['bucket', 'flow', 'unavailable', 'available'] as const
export type StreamEventName = (typeof STREAM_EVENTS)[number]

export interface StreamHandlers {
  onEvent: (name: StreamEventName, data: string) => void
  /** After a reconnect or an `available` event: refetch the gap with the GET endpoint. */
  onReconnect?: () => void
}

function detailOf(data: string): string {
  try {
    const parsed = JSON.parse(data) as { detail?: string }
    return parsed.detail || 'Telemetry unavailable'
  } catch {
    return data || 'Telemetry unavailable'
  }
}

/** One telemetry SSE stream; EventSource reconnects by itself. Never relies on Last-Event-ID. */
export function useTelemetryStream(url: string | null, handlers: StreamHandlers): { connected: boolean } {
  const [connected, setConnected] = useState(false)
  const ref = useRef(handlers)
  ref.current = handlers

  useEffect(() => {
    if (!url) {
      setConnected(false)
      return
    }
    const es = new EventSource(url)
    let opened = false
    es.onopen = () => {
      setConnected(true)
      if (opened) ref.current.onReconnect?.()
      opened = true
    }
    es.onerror = () => setConnected(false)
    const listeners = STREAM_EVENTS.map(name => {
      const listener = (e: MessageEvent) => {
        const data = String(e.data)
        if (name === 'unavailable') {
          markTelemetryUnavailable(detailOf(data))
        } else {
          markTelemetryAvailable()
          if (name === 'available') ref.current.onReconnect?.()
        }
        ref.current.onEvent(name, data)
      }
      es.addEventListener(name, listener as EventListener)
      return [name, listener] as const
    })
    return () => {
      listeners.forEach(([name, listener]) => es.removeEventListener(name, listener as EventListener))
      es.close()
    }
  }, [url])

  return { connected }
}
