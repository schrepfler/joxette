// Adapted from event-catalog/streamview (server/ui/index.html 1596-1780 at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React; Joxette's JsonView; trace from the entity cassette; "filter by this key".
import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { streamTimelineApi, type FilterChip, type StreamEvent, type StreamSource } from '../../api/streamTimeline'
import { tryParseValue } from '../../lib/encoding'
import { JsonView } from '../JsonView'
import { clock, duration } from './streamDraw'
import { eventKey, type TraceStep } from './streamLayout'
import { chipForJsonSelect } from './streamView'

export const PANEL_DEFAULT = 440
export const PANEL_MIN = 320
const PANEL_KEY = 'joxette.stream.panelWidth'

export interface StreamSidePanelProps {
  event: StreamEvent
  source: StreamSource
  trace: TraceStep[]
  traceLoading: boolean
  width: number
  onWidth(width: number): void
  onClose(): void
  onAddChip(chip: FilterChip): void
  onSelect(e: StreamEvent): void
  /** The panel is an overlay (narrow layouts): take focus when it opens and give it back when it closes. */
  focusOnOpen?: boolean
}

/** index.html 1614-1620: keep room for the timeline. */
export function clampPanelWidth(width: number): number {
  const most = Math.max(PANEL_MIN, Math.min(960, window.innerWidth - 420))
  return Math.round(Math.max(PANEL_MIN, Math.min(most, width)))
}

export function storedPanelWidth(): number {
  try {
    const n = Number(localStorage.getItem(PANEL_KEY))
    return n >= PANEL_MIN ? clampPanelWidth(n) : PANEL_DEFAULT
  } catch {
    return PANEL_DEFAULT
  }
}

export function StreamSidePanel(p: StreamSidePanelProps) {
  const handle = useRef<HTMLDivElement>(null)
  const drag = useRef<{ x: number; width: number } | null>(null)
  const value = useQuery({
    queryKey: ['stream', 'value', eventKey(p.event)],
    queryFn: () => streamTimelineApi.eventValue(p.event, p.source),
    staleTime: Infinity,
    retry: 1,
  })
  const parsed = tryParseValue(value.data ?? null)

  // Latest props for the listeners below, which are bound once.
  const latest = useRef(p)
  latest.current = p

  // index.html 1622-1650: drag the left edge; arrows step by 24 px; double-click resets.
  useEffect(() => {
    const el = handle.current
    if (!el) return
    const save = (w: number) => {
      try {
        localStorage.setItem(PANEL_KEY, String(w))
      } catch {
        // storage unavailable
      }
    }
    const down = (e: PointerEvent) => {
      if (e.button !== 0) return
      drag.current = { x: e.clientX, width: latest.current.width }
      el.classList.add('active')
      el.setPointerCapture?.(e.pointerId)
      e.preventDefault()
    }
    const move = (e: PointerEvent) => {
      if (drag.current) latest.current.onWidth(clampPanelWidth(drag.current.width + (drag.current.x - e.clientX)))
    }
    const up = () => {
      if (!drag.current) return
      drag.current = null
      el.classList.remove('active')
      save(latest.current.width)
    }
    const key = (e: KeyboardEvent) => {
      const step = e.key === 'ArrowLeft' ? 24 : e.key === 'ArrowRight' ? -24 : 0
      if (step) {
        e.preventDefault()
        e.stopPropagation()
        const w = clampPanelWidth(latest.current.width + step)
        latest.current.onWidth(w)
        save(w)
      }
    }
    const reset = () => {
      latest.current.onWidth(PANEL_DEFAULT)
      save(PANEL_DEFAULT)
    }
    el.addEventListener('pointerdown', down)
    el.addEventListener('pointermove', move)
    el.addEventListener('pointerup', up)
    el.addEventListener('pointercancel', up)
    el.addEventListener('keydown', key)
    el.addEventListener('dblclick', reset)
    return () => {
      el.removeEventListener('pointerdown', down)
      el.removeEventListener('pointermove', move)
      el.removeEventListener('pointerup', up)
      el.removeEventListener('pointercancel', up)
      el.removeEventListener('keydown', key)
      el.removeEventListener('dblclick', reset)
    }
  }, [])

  // As an overlay the panel covers the canvas: move focus in on open, and back on close.
  const panelRef = useRef<HTMLElement>(null)
  const focusOnOpen = p.focusOnOpen ?? false
  useEffect(() => {
    if (!focusOnOpen) return
    const before = document.activeElement instanceof HTMLElement ? document.activeElement : null
    panelRef.current?.focus()
    return () => {
      if (before && before.isConnected) before.focus()
    }
  }, [focusOnOpen])

  const [chipHint, setChipHint] = useState<string | null>(null)
  useEffect(() => setChipHint(null), [p.event])

  const e = p.event
  const t = Date.parse(e.timestamp)
  const place = p.trace.findIndex(s => eventKey(s.event) === eventKey(e))
  const cell = (name: string, v: string | number | null) => (
    <div><dt>{name}</dt><dd>{v === null || v === '' ? <span style={{ color: 'var(--ink-tertiary)' }}>none</span> : v}</dd></div>
  )

  return (
    <>
      <div ref={handle} className="sv-resizer" role="separator" aria-orientation="vertical" aria-label="Resize event panel"
        aria-valuenow={p.width} tabIndex={0} />
      <aside ref={panelRef} tabIndex={-1} className="sv-panel" style={{ width: p.width }} aria-label="Selected event" data-testid="stream-side-panel">
        <div className="sv-m-head">
          <div className="sv-m-title">
            <h2>{e.messageType ?? e.topic}</h2>
            <div className="sv-m-sub">{e.topic} · p{e.partition} · {e.offset}</div>
          </div>
          <button type="button" aria-label="Close" onClick={p.onClose}>×</button>
        </div>
        <div className="sv-m-body">
          <dl className="sv-meta">
            {cell('Time', clock(t, 'milli'))}
            {cell('Recorded', clock(Date.parse(e.recordedAt), 'milli'))}
            {cell('Key', e.key)}
            {cell('Lane', e.lane)}
            {cell('Colour', e.colour)}
            {cell('Entity', e.entity ? `${e.entity.type} / ${e.entity.id}` : null)}
          </dl>

          {e.entity ? (
            <>
              <h3>
                <span>Trace · {p.traceLoading ? 'loading…' : `${p.trace.length} events`}
                  {p.trace.length > 1 && ` · ${duration(p.trace[p.trace.length - 1].t - p.trace[0].t)}`}</span>
                {place >= 0 && <span style={{ fontFamily: 'var(--font-mono)' }}>{place + 1} / {p.trace.length}</span>}
              </h3>
              <ol className="sv-trace">
                {p.trace.map(step => {
                  const current = eventKey(step.event) === eventKey(e)
                  return (
                    <li key={eventKey(step.event)}>
                      <button type="button" className={current ? 'current' : undefined} aria-current={current || undefined}
                        data-testid="stream-trace-step" onClick={() => p.onSelect(step.event)}>
                        <span className="node" />
                        <span title={step.event.lane}>{step.event.lane}</span>
                        <span>{clock(step.t, 'milli')}</span>
                        <span>+{duration(step.sincePrevMs)}</span>
                      </button>
                    </li>
                  )
                })}
              </ol>
            </>
          ) : (
            <>
              <h3><span>Trace</span></h3>
              <p className="sv-hint" title="This topic has no entity routing, so its events cannot be traced">
                <button type="button" disabled aria-disabled="true" title="This topic has no entity routing">Trace</button>{' '}
                No entity routing for <code>{e.topic}</code>.
              </p>
              {e.key === '' ? (
                <p className="sv-hint">This event's key is empty, so it cannot be a filter.</p>
              ) : e.key !== null && (
                <button type="button" onClick={() => p.onAddChip({ mode: 'dim', key: 'key', value: e.key! })}>
                  Filter by this key
                </button>
              )}
            </>
          )}

          <h3><span>Value</span></h3>
          <p className="sv-hint" role="status">{chipHint ?? 'Click a value to add it as a filter chip.'}</p>
          {value.isLoading && <p className="sv-hint">Loading the event…</p>}
          {value.error && <p className="sv-error">The full value could not be loaded: {(value.error as Error).message}</p>}
          {parsed && typeof parsed.parsed === 'object' && parsed.parsed !== null ? (
            <JsonView src={parsed.parsed as object} collapsed={false} themed
              onSelect={(path, v) => {
                const chip = chipForJsonSelect(path, v)
                if (chip) {
                  setChipHint(null)
                  p.onAddChip(chip)
                } else {
                  setChipHint(v === '' ? 'Empty strings cannot be filters.'
                    : v !== null && typeof v === 'object' ? 'Click a single value, not an object or list.'
                    : 'This path cannot be a filter (keys must be simple names).')
                }
              }} />
          ) : value.data ? (
            <pre className="sv-meta" style={{ padding: 12, whiteSpace: 'pre-wrap' }}>{parsed?.raw ?? value.data}</pre>
          ) : !value.isLoading && !value.error ? (
            <p className="sv-hint">{e.preview ?? 'No value'}</p>
          ) : null}
        </div>
      </aside>
    </>
  )
}
