import { Store } from '@tanstack/store'
import { useEffect, useState } from 'react'

export const DEFAULT_SPAN_MS = 60 * 60 * 1000
export const MIN_SPAN_MS = 5 * 60 * 1000
/** Metrics retention: zooming out stops here. */
export const MAX_SPAN_MS = 90 * 24 * 60 * 60 * 1000

/** The one time window every telemetry view reads. Epoch ms; from/to are null while live. */
export interface TimeWindowState {
  live: boolean
  from: number | null
  to: number | null
  spanMs: number
}

export interface ResolvedWindow {
  live: boolean
  from: number
  to: number
  spanMs: number
}

export const timeWindowStore = new Store<TimeWindowState>({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })

export function clampSpan(ms: number): number {
  return Math.min(MAX_SPAN_MS, Math.max(MIN_SPAN_MS, ms))
}

/** Shows [from, to] and unpins the live edge. */
export function setWindow(from: number, to: number): void {
  const span = clampSpan(to - from)
  timeWindowStore.setState(() => ({ live: false, from: to - span, to, spanMs: span }))
}

/** Pins the right edge to now; keeps (or sets) the span. */
export function goLive(spanMs?: number): void {
  timeWindowStore.setState(s => ({ live: true, from: null, to: null, spanMs: clampSpan(spanMs ?? s.spanMs) }))
}

export function setLiveSpan(spanMs: number): void {
  goLive(spanMs)
}

export function resolveWindow(s: TimeWindowState, nowMs: number): ResolvedWindow {
  if (s.live || s.from === null || s.to === null) {
    return { live: true, from: nowMs - s.spanMs, to: nowMs, spanMs: s.spanMs }
  }
  return { live: false, from: s.from, to: s.to, spanMs: s.to - s.from }
}

export function parseWindowSearch(search: string): { from: number; to: number } | null {
  const p = new URLSearchParams(search)
  const f = p.get('from')
  const t = p.get('to')
  if (!f || !t) return null
  const from = Date.parse(f)
  const to = Date.parse(t)
  if (Number.isNaN(from) || Number.isNaN(to) || from >= to) return null
  return { from, to }
}

export function applyWindowToSearch(search: string, s: TimeWindowState): string {
  const p = new URLSearchParams(search)
  if (s.live || s.from === null || s.to === null) {
    p.delete('from')
    p.delete('to')
  } else {
    p.set('from', new Date(s.from).toISOString())
    p.set('to', new Date(s.to).toISOString())
  }
  const q = p.toString()
  return q ? `?${q}` : ''
}

export function formatSpan(ms: number): string {
  const minutes = Math.round(ms / 60_000)
  if (minutes < 60) return `${minutes}m`
  const hours = Math.round(minutes / 60)
  if (hours < 48) return `${hours}h`
  return `${Math.round(hours / 24)}d`
}

export function useTimeWindowState(): TimeWindowState {
  const [state, setState] = useState<TimeWindowState>(timeWindowStore.state)
  useEffect(() => {
    const sub = timeWindowStore.subscribe(() => setState(timeWindowStore.state))
    return () => sub.unsubscribe()
  }, [])
  return state
}

/** The window resolved against now (a live window moves with the clock on every render). */
export function useTimeWindow(): ResolvedWindow {
  return resolveWindow(useTimeWindowState(), Date.now())
}
