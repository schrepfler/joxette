// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React composition over chunked server data, the shared time window and URL state.
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore, type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import './stream.css'
import {
  streamQueryId, streamTimelineApi, type FilterChip, type LaneDimension, type StreamEvent, type StreamSource, type StreamQueryParams,
} from '../../api/streamTimeline'
import {
  ABS_MAX_SPAN_MS, ABS_MIN_SPAN_MS, goLive, resolveWindow, setWindow, URL_SPAN_BOUNDS, useTimeWindowState,
} from '../../stores/timeWindow'
import type { DatasetSummarySelection } from '../DatasetSummaryPanel'
import { useElementWidth } from '../../hooks/useElementWidth'
import { useStreamData } from '../../hooks/useStreamData'
import { useStreamUrlState } from '../../hooks/useStreamUrlState'
import { StreamCanvas, type CanvasLane } from './StreamCanvas'
import { StreamLanes, type GutterLane } from './StreamLanes'
import { PANEL_MIN, StreamSidePanel, storedPanelWidth } from './StreamSidePanel'
import { StreamToolbar } from './StreamToolbar'
import { colourIndex, readStreamColors, type StreamColors } from './streamDraw'
import { buildTrace, capLanes, eventKey, eventTime, laneHeight, moveLane, orderLanes, type TraceStep, type View } from './streamLayout'
import { selectedRefOf } from './streamUrlState'
import { fitRange, isDimmedBy, keyAction, sameCanvasLanes, summarySelectionOf, toggleSummaryChip } from './streamView'

export interface SummaryContext {
  from: string
  to: string
  selected: DatasetSummarySelection | null
  onSelect: (dimension: string, value: string | null) => void
}

export interface StreamTimelineProps {
  initialSource: StreamSource | null
  defaultLanesBy: LaneDimension
  /** The collapsible dataset summary panel, driven by the same window and chips. */
  summary?: (ctx: SummaryContext) => ReactNode
  /** Topic and entity pages fix their source; /timeline lets the user choose. */
  lockSource?: boolean
}

const LIMITS = { minMs: ABS_MIN_SPAN_MS, maxMs: ABS_MAX_SPAN_MS }
const EMPTY_TRACE: TraceStep[] = []
/** Entity history fetched around a selected event for its trace; keyed by the event, so panning never refetches it. */
const TRACE_RADIUS_MS = 7 * 24 * 3_600_000
/** `nowMs` ticks: at least once per second while live (useStreamData's contract), slowly otherwise. */
const LIVE_TICK_MS = 1000
const IDLE_TICK_MS = 10_000
/** A live summary window moves in whole minutes, so the summary is not refetched every tick. */
const SUMMARY_LIVE_QUANTUM_MS = 60_000

// Layout widths (px): stream.css's gutter, the summary column, and the canvas room kept beside the panels.
const GUTTER_W = 264
const SUMMARY_W = 260
const SUMMARY_COLLAPSED_W = 36
const MIN_STAGE_W = 320
/** stream.css turns the side panel into an overlay at this width, so it takes no room in the row. */
const OVERLAY_PANEL_QUERY = '(max-width: 1000px)'

function useStreamColors(): StreamColors {
  const [colors, setColors] = useState<StreamColors>(() => readStreamColors())
  useEffect(() => {
    const reread = () => setColors(readStreamColors())
    const mo = new MutationObserver(reread)
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'data-theme'] })
    const mq = window.matchMedia?.('(prefers-color-scheme: dark)')
    mq?.addEventListener?.('change', reread)
    return () => {
      mo.disconnect()
      mq?.removeEventListener?.('change', reread)
    }
  }, [])
  return colors
}

function useMediaQuery(query: string): boolean {
  return useSyncExternalStore(
    cb => {
      const mq = window.matchMedia?.(query)
      mq?.addEventListener?.('change', cb)
      return () => mq?.removeEventListener?.('change', cb)
    },
    () => window.matchMedia?.(query).matches ?? false,
  )
}

/** Returns the previous lanes array while the new one draws the same, so the canvas's identity-based dirty check holds. */
function useStableLanes(next: CanvasLane[]): CanvasLane[] {
  const ref = useRef(next)
  if (!sameCanvasLanes(ref.current, next)) ref.current = next
  return ref.current
}

function isEditable(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  return ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName) || target.isContentEditable
    || target.closest('[contenteditable=""], [contenteditable="true"]') !== null
}

export function StreamTimeline({ initialSource, defaultLanesBy, summary, lockSource = false }: StreamTimelineProps) {
  const [url, setUrl] = useStreamUrlState()
  const source = lockSource ? initialSource : url.source ?? initialSource
  const lanesBy = url.lanesBy ?? defaultLanesBy
  const colourBy = url.colourBy
  const colors = useStreamColors()

  // ---- window (shared 3b store) ----------------------------------------------------------
  const win = useTimeWindowState()
  const [nowMs, setNowMs] = useState(() => Date.now())
  useEffect(() => {
    setNowMs(Date.now())
    const id = window.setInterval(() => setNowMs(Date.now()), win.live ? LIVE_TICK_MS : IDLE_TICK_MS)
    return () => window.clearInterval(id)
  }, [win.live])
  const resolved = resolveWindow(win, nowMs)
  const view: View = useMemo(() => ({ t0: resolved.from, t1: resolved.to }), [resolved.from, resolved.to])
  const [history, setHistory] = useState<View[]>([])

  const mainRef = useRef<HTMLDivElement>(null)
  const mainWidth = useElementWidth(mainRef)
  const stageRef = useRef<HTMLDivElement>(null)
  const width = useElementWidth(stageRef)
  const [stageHeight, setStageHeight] = useState(400)
  useEffect(() => {
    const el = stageRef.current
    if (!el) return
    const ro = new ResizeObserver(entries => setStageHeight(Math.round(entries[0].contentRect.height)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  // ---- data -------------------------------------------------------------------------------
  const query: StreamQueryParams | null = useMemo(() => (source ? {
    source, lanesBy, colourBy, hide: url.filters.filter(f => f.mode === 'hide'), pinned: url.pinned,
  } : null), [source, lanesBy, colourBy, url.filters, url.pinned])
  const data = useStreamData({ query, view, live: resolved.live, widthPx: Math.max(1, width), nowMs })

  // ---- lanes --------------------------------------------------------------------------------
  const ordered = orderLanes(data.lanes.map(l => ({ lane: l.lane, total: l.total })),
    { pinned: url.pinned, hidden: url.hidden, order: url.order })
  const { visible, overflow } = capLanes(ordered)
  const byLane = new Map(data.lanes.map(l => [l.lane, l]))
  const laneColour = (lane: string) => url.colours[lane] ?? colors.palette[colourIndex(lane, colors.palette.length)]
  const colourOfValue = useCallback((v: string) => colors.palette[colourIndex(v, colors.palette.length)], [colors])
  const failed = data.failedChunks.length > 0
  const spanMs = view.t1 - view.t0

  const nextLanes: CanvasLane[] = visible.map(key => {
    const l = byLane.get(key)
    const status = l?.status
    return {
      key, label: key, colour: laneColour(key), mode: l?.mode ?? 'density', buckets: l?.buckets ?? [], events: l?.events ?? [],
      message: failed ? 'some data could not be loaded' : status === 'paused' ? 'not recording' : status === 'removed' ? 'removed' : null,
      messageTone: failed ? 'error' : 'warn',
    }
  })
  const otherBuckets = [...(data.other?.buckets ?? []), ...overflow.flatMap(k => byLane.get(k)?.buckets ?? [])]
  const otherValues = (data.other?.values ?? 0) + overflow.length
  if (otherValues > 0) {
    nextLanes.push({ key: '__other__', label: `other (${otherValues} values)`, colour: colors.faint, mode: 'density',
      buckets: otherBuckets, events: [], message: null, messageTone: 'warn' })
  }
  const canvasLanes = useStableLanes(nextLanes)
  const gutterLanes: GutterLane[] = canvasLanes.map(l => ({
    key: l.key, label: l.label, colour: l.colour, spanMs, pinned: url.pinned.includes(l.key),
    total: l.key === '__other__' ? (data.other?.total ?? 0) + overflow.reduce((n, k) => n + (byLane.get(k)?.total ?? 0), 0) : byLane.get(l.key)?.total ?? 0,
    status: byLane.get(l.key)?.status ?? null, error: failed, isOther: l.key === '__other__', otherValues,
  }))
  const lh = laneHeight(stageHeight, canvasLanes.length, false)
  const [scrollTop, setScrollTop] = useState(0)

  // ---- selection, trace -----------------------------------------------------------------------
  const [selected, setSelected] = useState<StreamEvent | null>(null)
  useEffect(() => {
    if (!url.selected) {
      setSelected(null)
      return
    }
    const hit = data.events.find(e => eventKey(e) === eventKey(url.selected!))
    if (hit) setSelected(hit)
  }, [url.selected, data.events])

  const select = useCallback((e: StreamEvent | null) => {
    setSelected(e)
    setUrl(s => ({ ...s, selected: e ? selectedRefOf(e) : null }))
    if (e && resolved.live) setWindow(view.t0, view.t1, URL_SPAN_BOUNDS)   // clicking an event unpins (index.html 1857)
  }, [setUrl, resolved.live, view.t0, view.t1])

  const selectedT = selected ? eventTime(selected) : 0
  const traceQuery = useQuery({
    queryKey: ['stream', 'trace', selected?.entity?.type, selected?.entity?.id, lanesBy, colourBy, selectedT],
    enabled: !!selected?.entity,
    queryFn: async ({ signal }) => {
      const entity = selected!.entity!
      const page = await streamTimelineApi.events({ source: { kind: 'entity', type: entity.type, id: entity.id }, lanesBy, colourBy, hide: [], pinned: [] },
        selectedT - TRACE_RADIUS_MS, selectedT + TRACE_RADIUS_MS, { limit: 2000 }, signal)
      return buildTrace(page.events)
    },
    staleTime: 60_000,
    retry: false,
  })
  const trace = selected?.entity ? traceQuery.data ?? EMPTY_TRACE : EMPTY_TRACE

  const remember = useCallback(() => setHistory(h => [...h.slice(-49), view]), [view])
  const showEvent = useCallback((e: StreamEvent) => {
    const t = eventTime(e)
    if (t < view.t0 || t >= view.t1) {
      remember()
      setWindow(t - spanMs / 2, t + spanMs / 2, URL_SPAN_BOUNDS)
    }
    select(e)
  }, [view.t0, view.t1, spanMs, remember, select])

  // ---- keyboard: ← → events, ↑ ↓ lanes, Esc closes (listener bound once, reads the latest state) ----
  const keyState = useRef({ events: data.events, selected, visible, select, showEvent })
  keyState.current = { events: data.events, selected, visible, select, showEvent }
  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => {
      // The canvas owns Shift+arrows and + / -; lane rows own Alt+arrows; popups claim Esc.
      if (ev.defaultPrevented || ev.shiftKey || ev.altKey || ev.metaKey || ev.ctrlKey) return
      if (isEditable(ev.target)) return
      if (ev.target instanceof Element && ev.target.closest('.sv-colour-menu, [role="dialog"], [role="menu"]')) return
      const s = keyState.current
      const action = keyAction(ev.key, s.events, s.selected, s.visible, ev)
      if (action === undefined || action === null) return
      if (action === 'close') {
        if (!s.selected) return
        ev.preventDefault()
        s.select(null)
        return
      }
      ev.preventDefault()
      s.showEvent(action)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  // ---- view changes ---------------------------------------------------------------------------
  const onView = useCallback((v: View, how: { remember: boolean; unpin: boolean }) => {
    if (how.remember) remember()
    if (resolved.live && !how.unpin) goLive(v.t1 - v.t0, URL_SPAN_BOUNDS)
    else setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
  }, [remember, resolved.live])

  const back = () => {
    const previous = history[history.length - 1]
    if (!previous) return
    setHistory(h => h.slice(0, -1))
    setWindow(previous.t0, previous.t1, URL_SPAN_BOUNDS)
  }
  const [fitError, setFitError] = useState<string | null>(null)
  const fit = async () => {
    if (!source) return
    setFitError(null)
    const v = await fitRange(source)
    if (v) {
      remember()
      setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
    } else {
      setFitError('No recorded range to fit')
    }
  }

  // ---- find --------------------------------------------------------------------------------------
  const [findResults, setFindResults] = useState<StreamEvent[] | null>(null)
  const [findError, setFindError] = useState<string | null>(null)
  const findSeq = useRef(0)
  const queryId = query ? streamQueryId(query) : ''
  useEffect(() => {
    findSeq.current++
    setFindResults(null)
    setFindError(null)
  }, [queryId])
  const onFind = async (find: string) => {
    if (!query) return
    const seq = ++findSeq.current
    setFindError(null)
    try {
      const page = await streamTimelineApi.events(query, view.t0, view.t1, { limit: 50, find })
      if (seq === findSeq.current) setFindResults(page.events)
    } catch (e) {
      if (seq !== findSeq.current) return
      setFindResults(null)
      setFindError((e as Error).message)
    }
  }
  const clearFind = useCallback(() => {
    findSeq.current++
    setFindResults(null)
  }, [])

  // ---- chips and summary -----------------------------------------------------------------------
  const setFilters = (filters: FilterChip[]) => setUrl(s => ({ ...s, filters }))
  const isDimmed = useMemo(() => isDimmedBy(url.filters, lanesBy, colourBy), [url.filters, lanesBy, colourBy])
  /** 'auto' collapses the summary when it would squeeze the canvas; the toggle makes it explicit. */
  const [summaryPref, setSummaryPref] = useState<'auto' | 'open' | 'closed'>('auto')
  const [panelWidth, setPanelWidth] = useState(storedPanelWidth)
  const overlayPanel = useMediaQuery(OVERLAY_PANEL_QUERY)

  // Room for the docked panels: at ~1280 px with the app nav the canvas would otherwise be squeezed out.
  const hasSummary = !!summary && !!source
  const panelDocked = !!selected && !!source && !overlayPanel
  const room = mainWidth - GUTTER_W - MIN_STAGE_W
  const summaryFits = mainWidth === 0 || room - (panelDocked ? PANEL_MIN : 0) >= SUMMARY_W
  const summaryExpanded = summaryPref === 'open' || (summaryPref === 'auto' && summaryFits)
  const summaryWidth = hasSummary ? (summaryExpanded ? SUMMARY_W : SUMMARY_COLLAPSED_W) : 0
  const shownPanelWidth = mainWidth === 0 ? panelWidth : Math.max(PANEL_MIN, Math.min(panelWidth, room - summaryWidth))

  const summaryQuantum = resolved.live ? SUMMARY_LIVE_QUANTUM_MS : 1
  const summaryFrom = Math.floor(view.t0 / summaryQuantum) * summaryQuantum
  const summaryTo = Math.floor(view.t1 / summaryQuantum) * summaryQuantum

  const empty = source !== null && !data.loading && !data.error && canvasLanes.length === 0
  const dataError = data.error && !failed ? data.error.message : data.error && failed && canvasLanes.length === 0 ? data.error.message : null

  return (
    <div className="sv-root" data-testid="stream-timeline">
      <StreamToolbar
        source={source} lockSource={lockSource} onSource={s => setUrl(u => ({ ...u, source: s, pinned: [], hidden: [], order: [], selected: null }))}
        lanesBy={lanesBy} colourBy={colourBy}
        onLanesBy={d => setUrl(u => ({ ...u, lanesBy: d, pinned: [], hidden: [], order: [], colours: {} }))}
        onColourBy={d => setUrl(u => ({ ...u, colourBy: d }))}
        filters={url.filters} onFilters={setFilters}
        hidden={url.hidden} onUnhide={l => setUrl(u => ({ ...u, hidden: u.hidden.filter(x => x !== l) }))}
        onFind={find => void onFind(find)} findResults={findResults} findError={findError}
        onPickFind={e => { clearFind(); showEvent(e) }} onClearFind={clearFind}
        canBack={history.length > 0} onBack={back} onFit={() => void fit()} onLive={() => setHistory([])}
        error={dataError ?? fitError}
      />
      <div className="sv-main" ref={mainRef}>
        <StreamLanes
          lanes={gutterLanes} laneHeight={lh} scrollTop={scrollTop} onScroll={setScrollTop} palette={colors.palette}
          onColour={(lane, c) => setUrl(u => {
            const colours = { ...u.colours }
            if (c) colours[lane] = c
            else delete colours[lane]
            return { ...u, colours }
          })}
          onPin={lane => setUrl(u => ({ ...u, pinned: u.pinned.includes(lane) ? u.pinned.filter(x => x !== lane) : [...u.pinned, lane].slice(0, 50) }))}
          onHide={lane => setUrl(u => ({ ...u, hidden: [...u.hidden, lane] }))}
          onReorder={(lane, before) => setUrl(u => ({ ...u, order: moveLane(visible, lane, before === '__other__' ? null : before) }))}
          onRetry={data.retry}
        />
        <div ref={stageRef} style={{ flex: 1, minWidth: 0, position: 'relative', display: 'flex' }}>
          <StreamCanvas
            lanes={canvasLanes} view={view} live={resolved.live} stepSeconds={data.step} laneHeight={lh} scrollTop={scrollTop}
            limits={LIMITS} compact={false} selectedKey={selected ? eventKey(selected) : null} trace={trace}
            isDimmed={isDimmed} colourOfValue={colourOfValue} onView={onView} onSelect={select}
          />
          {source === null && <div className="sv-empty">Choose one or more recorded topics to begin.</div>}
          {empty && <div className="sv-empty">No events in this range. Zoom out or press Fit.</div>}
        </div>
        {selected && source && (
          <StreamSidePanel
            event={selected} source={source} trace={trace} traceLoading={traceQuery.isLoading}
            width={shownPanelWidth} onWidth={setPanelWidth} onClose={() => select(null)}
            onAddChip={chip => setFilters([...url.filters.filter(c => !(c.key === chip.key && c.value === chip.value)), chip])}
            onSelect={showEvent}
          />
        )}
        {hasSummary && (
          <div className="sv-summary" style={{ width: summaryWidth }} data-testid="stream-summary">
            <button type="button" className="sv-summary-toggle" aria-expanded={summaryExpanded}
              aria-label={summaryExpanded ? 'Collapse dataset summary' : 'Expand dataset summary'}
              onClick={() => setSummaryPref(summaryExpanded ? 'closed' : 'open')}>{summaryExpanded ? '›' : '‹'}</button>
            {summaryExpanded && summary!({
              from: new Date(summaryFrom).toISOString(), to: new Date(summaryTo).toISOString(),
              selected: summarySelectionOf(url.filters),
              onSelect: (dimension, value) => setFilters(toggleSummaryChip(url.filters, dimension, value)),
            })}
          </div>
        )}
      </div>
      <footer className="sv-footer">
        <span>{data.visibleTotal.toLocaleString()} events in view · {data.eventsMode ? 'events' : `density, ${data.step} s buckets`}
          {resolved.live && (data.connected ? ' · live' : ' · reconnecting…')}</span>
        <span className="hints"><kbd>drag</kbd> pan <kbd>shift</kbd> <kbd>drag</kbd> zoom to a range <kbd>scroll</kbd> zoom
          {' '}<kbd>click</kbd> inspect <kbd>←</kbd><kbd>→</kbd> events <kbd>↑</kbd><kbd>↓</kbd> lanes <kbd>Esc</kbd> close</span>
      </footer>
    </div>
  )
}
