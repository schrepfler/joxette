import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'

/** The live span a page opens on: the last 15 minutes. */
export const DEFAULT_SPAN_MS = 15 * 60 * 1000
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

/** Per-call span limits; defaults are the metrics limits (5 min … 90 d). */
export interface SpanBounds { minSpanMs?: number; maxSpanMs?: number }

/** The stream timeline zooms to single events and shows a year of entity history. */
export const ABS_MIN_SPAN_MS = 1000
export const ABS_MAX_SPAN_MS = 400 * 24 * 60 * 60 * 1000
/** Bounds for windows that come from a URL or from the stream timeline. */
export const URL_SPAN_BOUNDS: Required<SpanBounds> = { minSpanMs: ABS_MIN_SPAN_MS, maxSpanMs: ABS_MAX_SPAN_MS }

export function clampSpan(ms: number, bounds: SpanBounds = {}): number {
  return Math.min(bounds.maxSpanMs ?? MAX_SPAN_MS, Math.max(bounds.minSpanMs ?? MIN_SPAN_MS, ms))
}

/** Shows [from, to] and unpins the live edge. */
export function setWindow(from: number, to: number, bounds: SpanBounds = {}): void {
  const span = clampSpan(to - from, bounds)
  timeWindowStore.setState(() => ({ live: false, from: to - span, to, spanMs: span }))
}

/** Pins the right edge to now; keeps (or sets) the span. */
export function goLive(spanMs?: number, bounds: SpanBounds = {}): void {
  timeWindowStore.setState(s => ({ live: true, from: null, to: null, spanMs: clampSpan(spanMs ?? s.spanMs, bounds) }))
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

const ISO_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})$/

export function parseWindowSearch(search: string): { from: number; to: number } | null {
  const p = new URLSearchParams(search)
  const f = p.get('from')
  const t = p.get('to')
  if (!f || !t || !ISO_RE.test(f) || !ISO_RE.test(t)) return null
  const from = Date.parse(f)
  const to = Date.parse(t)
  if (Number.isNaN(from) || Number.isNaN(to) || from >= to) return null
  return { from, to }
}

export function applyWindowToSearch(search: string, s: TimeWindowState): string {
  const live = s.live || s.from === null || s.to === null
  const cur = parseRawWindow(search)
  if (live ? cur.from === null && cur.to === null : cur.from === new Date(s.from as number).toISOString() && cur.to === new Date(s.to as number).toISOString()) {
    return search
  }
  // Keep every other raw segment byte-for-byte.
  const segs = search.replace(/^\?/, '').split('&').filter(x => x !== '' && !/^(from|to)(=|$)/.test(x))
  if (!live) {
    segs.push(`from=${new Date(s.from as number).toISOString()}`, `to=${new Date(s.to as number).toISOString()}`)
  }
  return segs.length ? `?${segs.join('&')}` : ''
}

function parseRawWindow(search: string): { from: string | null; to: string | null } {
  const p = new URLSearchParams(search)
  return { from: p.get('from'), to: p.get('to') }
}

export function formatSpan(ms: number): string {
  const minutes = Math.round(ms / 60_000)
  if (minutes < 60) return `${minutes}m`
  const hours = Math.round(minutes / 60)
  if (hours < 48) return `${hours}h`
  return `${Math.round(hours / 24)}d`
}

export function useTimeWindowState(): TimeWindowState {
  return useSyncExternalStore(
    cb => timeWindowStore.subscribe(cb).unsubscribe,
    () => timeWindowStore.state,
  )
}

/** The window resolved against now (a live window moves with the clock on every render). */
export function useTimeWindow(): ResolvedWindow {
  return resolveWindow(useTimeWindowState(), Date.now())
}
