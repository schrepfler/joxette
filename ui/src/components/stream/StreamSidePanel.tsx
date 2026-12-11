// Adapted from event-catalog/streamview (server/ui/index.html 1596-1780 at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React; StreamView's JSON preview (StreamJson); Kafka meta and headers; trace from the entity cassette; "filter by this key".
import { useEffect, useId, useRef, useState, type KeyboardEvent as ReactKeyboardEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { matcherTypeOf, streamTimelineApi, type FilterChip, type StreamEvent, type StreamSource } from '../../api/streamTimeline'
import { useDebounce } from '../../hooks/useDebounce'
import { tryParseValue } from '../../lib/encoding'
import { clock, duration } from './streamDraw'
import { copyText, StreamHeaders, StreamJson, useFlash } from './StreamJson'
import { microTime } from './streamJsonLines'
import { eventKey, type TraceStep } from './streamLayout'
import { useDisplayValue } from './matcherLabels'

export type PanelTab = 'message' | 'trace'

export const PANEL_DEFAULT = 440
export const PANEL_MIN = 320
/** The full record is asked for once stepping (← / → key repeat) has settled on an event this long (I5). */
export const RECORD_SETTLE_MS = 150
const PANEL_KEY = 'joxette.stream.panelWidth'

export interface StreamSidePanelProps {
  event: StreamEvent
  source: StreamSource
  trace: TraceStep[]
  traceLoading: boolean
  /** The trace window still had more events than one page: the trace shows those around this event. */
  traceTruncated?: boolean
  /** The panel's lane and colour dimensions: a `matcher:<type>` one adds the event's matcher, by label, to the message tab. */
  lanesBy?: string
  colourBy?: string | null
  width: number
  onWidth(width: number): void
  onClose(): void
  /** The current chips, to mark value buttons that already filter. */
  filters: FilterChip[]
  onAddChip(chip: FilterChip): void
  /** A value or header click: remove the matching chip, or add it as a dim chip. */
  onToggleChip(chip: FilterChip): void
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
  // One record request per settled selection, not per step: the meta grid and preview show at once, the
  // full value once the selection has been still for RECORD_SETTLE_MS. A request for an event that is no
  // longer selected loses its observer and is aborted (the signal reaches fetch).
  const key = eventKey(p.event)
  const settledKey = useDebounce(key, RECORD_SETTLE_MS)
  const record = useQuery({
    queryKey: ['stream', 'record', key],
    queryFn: ({ signal }) => streamTimelineApi.eventRecord(p.event, p.source, signal),
    enabled: settledKey === key,
    staleTime: Infinity,
    retry: 1,
  })
  const recordPending = record.isLoading || (settledKey !== key && record.data === undefined)
  const [copyLabel, flashCopy] = useFlash('Copy JSON', 1400)
  const [traceCopyLabel, flashTraceCopy] = useFlash('Copy', 1600)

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

  const e = p.event
  // Message / Trace tabs: the choice survives selecting other events; without an entity there is no Trace tab.
  const [tab, setTab] = useState<PanelTab>('message')
  if (tab === 'trace' && !e.entity) setTab('message')
  const shown: PanelTab = tab === 'trace' && e.entity ? 'trace' : 'message'
  const tabs: PanelTab[] = e.entity ? ['message', 'trace'] : ['message']
  const ids = useId()
  const tabRefs = useRef<Partial<Record<PanelTab, HTMLButtonElement | null>>>({})
  // ARIA tabs: ← → (and Home / End) move between tabs. preventDefault keeps the timeline's window-level arrows out.
  const tabKey = (ev: ReactKeyboardEvent) => {
    const at = tabs.indexOf(shown)
    const to = ev.key === 'ArrowRight' ? (at + 1) % tabs.length : ev.key === 'ArrowLeft' ? (at - 1 + tabs.length) % tabs.length
      : ev.key === 'Home' ? 0 : ev.key === 'End' ? tabs.length - 1 : -1
    if (to < 0) return
    ev.preventDefault()
    setTab(tabs[to])
    tabRefs.current[tabs[to]]?.focus()
  }
  const place = p.trace.findIndex(s => eventKey(s.event) === eventKey(e))
  // index.html 1710: an absent value is a muted "none".
  const cell = (name: string, v: string | number | null) => (
    <div><dt>{name}</dt><dd>{v === null || v === '' ? <span className="sv-none">none</span> : v}</dd></div>
  )
  const rec = record.data ?? null
  // The matcher dimensions in use: the id each carries for this event, shown by label.
  const display = useDisplayValue()
  const matcherCells: [string, string | null][] = [
    ...(p.lanesBy && matcherTypeOf(p.lanesBy) !== null ? [[p.lanesBy, e.lane] as [string, string | null]] : []),
    ...(p.colourBy && matcherTypeOf(p.colourBy) !== null && p.colourBy !== p.lanesBy ? [[p.colourBy, e.colour] as [string, string | null]] : []),
  ]

  // index.html 1734-1741: the record as JSON, the value parsed when it is JSON.
  const copyRecord = async () => {
    if (!rec) return
    const parsed = tryParseValue(rec.value)
    const json = JSON.stringify({
      topic: e.topic, partition: e.partition, offset: e.offset, timestamp: e.timestamp, key: e.key,
      headers: rec.headers, value: parsed ? parsed.parsed : rec.value,
    }, null, 2)
    try {
      await copyText(json)
      flashCopy('Copied')
    } catch {
      flashCopy('Copy failed')
    }
  }
  // index.html 1744-1751: every event of the trace, as the timeline has them.
  const copyTrace = async () => {
    try {
      await copyText(JSON.stringify(p.trace.map(s => s.event), null, 2))
      flashTraceCopy(`Copied ${p.trace.length} events`)
    } catch {
      flashTraceCopy('Copy failed')
    }
  }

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
        {e.entity && (
          <div className="sv-tabs" role="tablist" aria-label="Event panel" onKeyDown={tabKey}>
            {tabs.map(t => (
              <button key={t} type="button" role="tab" id={`${ids}-tab-${t}`} aria-controls={`${ids}-panel-${t}`}
                aria-selected={shown === t} tabIndex={shown === t ? 0 : -1} data-testid={`stream-tab-${t}`}
                ref={el => { tabRefs.current[t] = el }} onClick={() => setTab(t)}>
                {t === 'message' ? 'Message' : `Trace (${p.traceLoading ? '…' : `${p.trace.length}${p.traceTruncated ? '+' : ''}`})`}
              </button>
            ))}
          </div>
        )}
        <div className="sv-m-body" role={e.entity ? 'tabpanel' : undefined} id={`${ids}-panel-${shown}`}
          aria-labelledby={e.entity ? `${ids}-tab-${shown}` : undefined} data-testid={`stream-panel-${shown}`}>
          {shown === 'message' ? (
            <>
              <dl className="sv-meta">
                {cell('Topic', e.topic)}
                {cell('Partition', e.partition)}
                {cell('Offset', e.offset)}
                {cell('Kafka timestamp', microTime(e.timestamp))}
                {cell('Recorded at', e.recordedAt ? microTime(e.recordedAt) : null)}
                {cell('Key', e.key)}
                {cell('Message type', e.messageType)}
                {cell('Entity', e.entity ? `${e.entity.type} / ${e.entity.id}` : null)}
                {matcherCells.map(([dimension, value]) => cell(`Matcher · ${matcherTypeOf(dimension)}`, value === null ? null : display(dimension, value)))}
              </dl>

              {!e.entity && (
                <div className="sv-meta-offer">
                  <p className="sv-hint" title="This topic has no entity routing, so its events cannot be traced">
                    No entity routing for <code>{e.topic}</code>, so this event has no trace.
                  </p>
                  {e.key === '' ? (
                    <p className="sv-hint">This event's key is empty, so it cannot be a filter.</p>
                  ) : e.key !== null && (
                    <button type="button" onClick={() => p.onAddChip({ mode: 'dim', key: 'key', value: e.key! })}>
                      Filter by this key
                    </button>
                  )}
                </div>
              )}

              {rec && rec.headers.length > 0 && (
                <>
                  <h3><span>Headers · {rec.headers.length}</span></h3>
                  <StreamHeaders headers={rec.headers} filters={p.filters} onToggleChip={p.onToggleChip} />
                </>
              )}

              <h3>
                <span>Value</span>
                {rec && <button type="button" onClick={() => void copyRecord()} data-testid="stream-copy-json">{copyLabel}</button>}
              </h3>
              {rec?.value != null && (
                <p className="sv-hint">Click an underlined value to add it as a filter. Click it again to remove it.</p>
              )}
              {recordPending && <p className="sv-hint">Loading the event…</p>}
              {record.error && <p className="sv-error">The full value could not be loaded: {(record.error as Error).message}</p>}
              {rec?.value != null ? (
                <StreamJson key={eventKey(e)} raw={rec.value} filters={p.filters} onToggleChip={p.onToggleChip} />
              ) : !record.error ? (
                // The preview at once (and while the full value loads), or when there is no full value.
                <p className="sv-hint" data-testid="stream-preview">{e.preview ?? 'No value'}</p>
              ) : null}
            </>
          ) : (
            <>
              <h3>
                <span>Trace · {p.traceLoading ? 'loading…' : `${p.trace.length} events`}
                  {p.trace.length > 1 && ` · ${duration(p.trace[p.trace.length - 1].t - p.trace[0].t)}`}
                  {!p.traceLoading && p.traceTruncated && <span data-testid="stream-trace-truncated"> · more not shown (busy entity: showing events near this one; the trace is longer)</span>}</span>
                <span className="sv-h3-tools">
                  {p.trace.length > 0 && (
                    <button type="button" title="Copy this trace's events as JSON (previews, not full values)" onClick={() => void copyTrace()}
                      data-testid="stream-trace-copy">{traceCopyLabel}</button>
                  )}
                  {place >= 0 && <span style={{ fontFamily: 'var(--font-mono)' }}>{place + 1} / {p.trace.length}</span>}
                </span>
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
                        <span>+{duration(step.sinceFirstMs)}</span>
                      </button>
                    </li>
                  )
                })}
              </ol>
            </>
          )}
        </div>
      </aside>
    </>
  )
}
