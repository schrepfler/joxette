import { useEffect, useRef, useState } from 'react'
import { dimKeyFromParams, markJudged, type LaneStatusEvent, type StreamEvent } from '../api/streamTimeline'
import { markStreamAvailable, markStreamUnavailable } from '../stores/streamStatus'

export const FOLLOW_EVENTS = ['event', 'lane-status', 'unavailable', 'available'] as const
export const FOLLOW_RECONNECT_BASE_MS = 1000
export const FOLLOW_RECONNECT_MAX_MS = 30_000
const EVENT_SOURCE_CLOSED = 2

export interface FollowHandlers {
  onEvent(e: StreamEvent): void
  onLaneStatus(s: LaneStatusEvent): void
  /** After a reconnect or an `available` event: refetch the gap from the end of the loaded data. */
  onReconnect(): void
  /**
   * Every open of the connection: `first` for the first open of this URL (a reconnect is not first), `dimKey` the dim
   * chips its URL sent (`dimKeyFromParams`).
   */
  onOpen?(open: { first: boolean; dimKey: string }): void
}

function parse<T>(data: string): T | null {
  try {
    return JSON.parse(data) as T
  } catch {
    return null
  }
}

/**
 * One /v1/timeline/follow connection, the same shape as useTelemetryStream: the browser retries while
 * CONNECTING; once it gives up (CLOSED) we reopen with capped exponential backoff, reset on open.
 * Never relies on Last-Event-ID. Updates streamStatusStore, not the telemetry banner.
 */
export function useStreamFollow(url: string | null, handlers: FollowHandlers): { connected: boolean } {
  const [connected, setConnected] = useState(false)
  const ref = useRef(handlers)
  ref.current = handlers
  const timerRef = useRef<number | undefined>(undefined)

  useEffect(() => {
    setConnected(false)
    if (!url) return
    let opened = false
    let attempt = 0
    // the dim chips this connection sent: its events' `dimmed` answers those
    const dimKey = dimKeyFromParams(new URL(url, window.location.href).searchParams.getAll('dim'))
    let disposed = false
    let detach: () => void = () => {}

    const connect = () => {
      const es = new EventSource(url)
      es.onopen = () => {
        attempt = 0
        setConnected(true)
        if (opened) ref.current.onReconnect()
        ref.current.onOpen?.({ first: !opened, dimKey })
        opened = true
      }
      const listeners = FOLLOW_EVENTS.map(name => {
        const listener = (e: MessageEvent) => {
          const data = String(e.data)
          if (name === 'event') {
            const ev = parse<StreamEvent>(data)
            if (ev) {
              markJudged([ev], dimKey)
              ref.current.onEvent(ev)
            }
          } else if (name === 'lane-status') {
            const s = parse<LaneStatusEvent>(data)
            if (s) ref.current.onLaneStatus(s)
          } else if (name === 'unavailable') {
            markStreamUnavailable(parse<{ detail?: string }>(data)?.detail ?? 'Recordings unavailable')
          } else {
            markStreamAvailable()
            ref.current.onReconnect()
          }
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
          const delay = Math.min(FOLLOW_RECONNECT_BASE_MS * 2 ** attempt, FOLLOW_RECONNECT_MAX_MS)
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
