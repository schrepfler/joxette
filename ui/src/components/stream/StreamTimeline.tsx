// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React composition over chunked server data, the shared time window and URL state.
import { useRouter } from '@tanstack/react-router'
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore, type ReactNode } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { dropTargetForElements } from '@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter'
import { Debouncer } from '@tanstack/pacer'
import './stream.css'
import {
  encodeFilter, entityTypeOf, isServerFilter, streamQueryId, streamTimelineApi, type FilterChip, type FilterKey, type LaneDimension, type StreamEvent, type StreamSource, type StreamQueryParams,
} from '../../api/streamTimeline'
import {
  ABS_MAX_SPAN_MS, ABS_MIN_SPAN_MS, goLive, resolveWindow, setWindow, URL_SPAN_BOUNDS, useTimeWindowState,
} from '../../stores/timeWindow'
import type { DatasetSummarySelection } from '../DatasetSummaryPanel'
import { URL_WRITE_SETTLE_MS } from '../TimeWindowUrlSync'
import { useDebounce } from '../../hooks/useDebounce'
import { useElementWidth } from '../../hooks/useElementWidth'
import { useStreamData } from '../../hooks/useStreamData'
import { useStreamGrouping } from '../../hooks/useStreamGrouping'
import { useStreamUrlState } from '../../hooks/useStreamUrlState'
import { claimSelection, streamSelectionOwner, useSelectionOwner } from '../../stores/streamSelection'
import { clearViewHistory, pushView } from '../../stores/streamViewHistory'
import { StreamCanvas, type CanvasLane } from './StreamCanvas'
import { StreamLanes, type GutterLane } from './StreamLanes'
import { toggleValueChip } from './streamJsonLines'
import { colourEntityTypes, colourForLanes } from './streamGrouping'
import { dropOnPanel, isLaneDrag, panelFromLegend } from './streamSplit'
import { PANEL_MIN, RECORD_SETTLE_MS, StreamSidePanel, storedPanelWidth } from './StreamSidePanel'
import { StreamToolbar } from './StreamToolbar'
import { ColourLegend, type ColourLegendProps } from './StreamLegend'
import { StreamWindowControls } from './StreamWindowControls'
import { HEADER_KEYS_LIMIT, HEADER_KEYS_SCOPE_MS, headerKeyOptions, type HeaderKeySuggest, type ValueSuggest } from './streamSuggest'
import { clock, colourIndex, readStreamColors, short, type StreamColors } from './streamDraw'
import {
  buildTrace, capLanes, chunkWidthMs, eventKey, eventTime, laneHeight, minimalManualOrder, moveLane, orderLanes, stableLaneOrder, type TraceStep, type View,
} from './streamLayout'
import { applyPanelsToSearch, encodeSource, MAX_PANELS, parseStreamSearch, selectedRefOf, type SelectedRef, type StreamUrlState } from './streamUrlState'
import {
  applyFit, colourLegend, dimSupport, fetchSelectedEvent, fetchTrace, isDimmedBy, keyAction, sameCanvasLanes, summarySelectionOf,
  toggleLegendChip, toggleSummaryChip, traceWindow, centredTraceWindow, type DimSupport, type TraceFetch,
} from './streamView'
import { useMergedBuckets } from './useMergedBuckets'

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
  /** Which stacked timeline this is: its URL params are `p<panel>.*`. */
  panel?: number
  /** Back, Fit and the time window in the toolbar; false when the page shows them once for every panel. */
  windowControls?: boolean
  /** Shown above the toolbar (a stacked panel's title and controls). */
  header?: ReactNode
  /** /timeline: Alt-drag a lane out into a new timeline, and take lanes dropped from other timelines. */
  split?: boolean
  /** /timeline: the legend's "Open in a new timeline" adds this panel (like a drop on the zone); null when the page is full. */
  onAddPanel?: ((s: StreamUrlState) => void) | null
}

const LIMITS = { minMs: ABS_MIN_SPAN_MS, maxMs: ABS_MAX_SPAN_MS }
const EMPTY_TRACE: TraceStep[] = []
interface TraceData { steps: TraceStep[]; truncated: boolean }
/** `nowMs` ticks: at least once per second while live (useStreamData's contract), slowly otherwise. */
const LIVE_TICK_MS = 1000
const IDLE_TICK_MS = 10_000
/** A live summary window moves in whole minutes, so the summary is not refetched every tick. */
const SUMMARY_LIVE_QUANTUM_MS = 60_000
/** A pinned summary window follows the view once it has settled (a drag would refetch on every move). */
const SUMMARY_SETTLE_MS = 300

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

/**
 * The colour value under the canvas pointer, outside React state: the canvas reports a change, and only the legend
 * subscribes, so a pointer move over the canvas never re-renders the timeline (or its canvas).
 */
function valueStore<T>(initial: T) {
  let value = initial
  const listeners = new Set<() => void>()
  return {
    get: () => value,
    set: (next: T) => {
      if (Object.is(next, value)) return
      value = next
      for (const l of listeners) l()
    },
    subscribe: (l: () => void) => {
      listeners.add(l)
      return () => { listeners.delete(l) }
    },
  }
}
type ValueStore<T> = ReturnType<typeof valueStore<T>>

/** The legend with `current` read from the canvas's hover store. */
function HoverColourLegend({ hover, ...props }: Omit<ColourLegendProps, 'current'> & { hover: ValueStore<string | null> }) {
  const current = useSyncExternalStore(hover.subscribe, hover.get)
  return <ColourLegend {...props} current={current} />
}

function isEditable(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  return ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName) || target.isContentEditable
    || target.closest('[contenteditable=""], [contenteditable="true"]') !== null
}

export function StreamTimeline({
  initialSource, defaultLanesBy, summary, lockSource = false, panel = 0, windowControls = true, header, split = false, onAddPanel = null,
}: StreamTimelineProps) {
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  // A timeline with its own window controls owns the Back history: it starts empty.
  useEffect(() => { if (windowControls) clearViewHistory() }, [windowControls])
  /** On a page with other panels (they have headers): the crosshair is shared through streamHoverStore. */
  const stacked = header !== undefined
  const rootRef = useRef<HTMLDivElement>(null)
  const [url, setUrl] = useStreamUrlState(panel)
  const source = lockSource ? initialSource : url.source ?? initialSource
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
  // The URL's lanes win, then the grouping remembered for this source, then a first-visit default from /timeline/fields.
  const { grouping, fields, remember: rememberGrouping } = useStreamGrouping(source, url, defaultLanesBy, view)
  const lanesBy = grouping?.lanesBy ?? defaultLanesBy
  const colourBy = grouping?.colourBy ?? null
  // An entity:<type> dimension is a 400 on an entity source; an entity type source offers its own type only.
  const entityTypes = useMemo(() => (source?.kind === 'topics' ? fields?.entityTypes ?? []
    : source?.kind === 'entityType' ? [source.type] : []), [source, fields])

  const mainRef = useRef<HTMLDivElement>(null)
  const mainWidth = useElementWidth(mainRef) ?? 0
  const stageRef = useRef<HTMLDivElement>(null)
  const stageWidth = useElementWidth(stageRef)
  /** Nothing is requested before the stage has a measured width: a placeholder width would ask for the wrong step (ledger #24). */
  const measured = stageWidth !== null && stageWidth > 0
  const width = stageWidth ?? 0
  const [stageHeight, setStageHeight] = useState(400)
  useEffect(() => {
    const el = stageRef.current
    if (!el) return
    const ro = new ResizeObserver(entries => setStageHeight(Math.round(entries[0].contentRect.height)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  // ---- data -------------------------------------------------------------------------------
  // Nothing is requested until the grouping is known (a first visit waits for /timeline/fields).
  const query: StreamQueryParams | null = useMemo(() => (source && grouping ? {
    source, lanesBy, colourBy, hide: url.filters, pinned: url.pinned,
  } : null), [source, grouping, lanesBy, colourBy, url.filters, url.pinned])
  const data = useStreamData({ query: measured ? query : null, view, live: resolved.live, widthPx: Math.max(1, width), nowMs })

  // ---- lanes --------------------------------------------------------------------------------
  // P6: the automatic order is kept across window changes (counts in the window would reshuffle lanes on
  // every zoom); a new source or lane dimension starts it again. Pins and the manual order still win.
  const laneTotals = data.lanes.map(l => ({ lane: l.lane, total: l.total }))
  const autoKey = `${source ? encodeSource(source) : ''}\u0000${lanesBy}`
  const autoOrder = useRef<{ key: string; order: string[] }>({ key: autoKey, order: [] })
  const previousAuto = autoOrder.current.key === autoKey ? autoOrder.current.order : []
  const auto = stableLaneOrder(previousAuto, laneTotals)
  // Committed only once the view's chunks have loaded: new lanes are placed by their complete counts (not
  // by whichever chunk answered first), and a lane missing while chunks load is not forgotten.
  if (!data.loading) autoOrder.current = { key: autoKey, order: auto }
  const ordered = orderLanes(laneTotals, { pinned: url.pinned, hidden: url.hidden, order: url.order }, auto)
  const { visible, overflow } = capLanes(ordered)
  const byLane = new Map(data.lanes.map(l => [l.lane, l]))
  const laneColour = (lane: string) => url.colours[lane] ?? colors.palette[colourIndex(lane, colors.palette.length)]
  const colourOfValue = useCallback((v: string) => colors.palette[colourIndex(v, colors.palette.length)], [colors])
  const failed = data.failedChunks.length > 0
  const spanMs = view.t1 - view.t0
  // A failed chunk marks the lanes only while it covers part of the view (every lane shares the chunk).
  const chunkMs = chunkWidthMs(data.step)
  const failedInView = data.failedChunks.some(s => s < view.t1 && s + chunkMs > view.t0)

  const nextLanes: CanvasLane[] = visible.map(key => {
    const l = byLane.get(key)
    const status = l?.status
    return {
      key, label: key, colour: laneColour(key), mode: l?.mode ?? 'density', buckets: l?.buckets ?? [], events: l?.events ?? [],
      // The recorder state wins: "not recording" explains a gap better than a load error does.
      message: status === 'paused' ? 'not recording' : status === 'removed' ? 'removed' : failedInView ? 'some data could not be loaded' : null,
      messageTone: status === 'paused' || status === 'removed' || !failedInView ? 'warn' : 'error',
    }
  })
  const otherBuckets = useMergedBuckets([
    ...(data.other ? [data.other.buckets] : []),
    ...overflow.flatMap(k => { const b = byLane.get(k)?.buckets; return b ? [b] : [] }),
  ])
  const otherValues = (data.other?.values ?? 0) + overflow.length
  if (otherValues > 0) {
    nextLanes.push({ key: '__other__', label: `other (${otherValues} values)`, colour: colors.faint, mode: 'density',
      buckets: otherBuckets, events: [], message: null, messageTone: 'warn' })
  }
  const canvasLanes = useStableLanes(nextLanes)
  const gutterLanes: GutterLane[] = canvasLanes.map(l => ({
    key: l.key, label: l.label, colour: l.colour, spanMs, pinned: url.pinned.includes(l.key),
    total: l.key === '__other__' ? (data.other?.total ?? 0) + overflow.reduce((n, k) => n + (byLane.get(k)?.total ?? 0), 0) : byLane.get(l.key)?.total ?? 0,
    status: byLane.get(l.key)?.status ?? null, error: failedInView, isOther: l.key === '__other__', otherValues,
  }))
  const lh = laneHeight(stageHeight, canvasLanes.length, false)
  const [scrollTop, setScrollTop] = useState(0)

  // ---- selection, trace -----------------------------------------------------------------------
  const [selected, setSelected] = useState<StreamEvent | null>(null)
  const selectedRef = useRef(selected)
  selectedRef.current = selected
  const queryId = query ? streamQueryId(query) : ''

  // I1: the selection is state at once; its ?sel= write waits until stepping settles (key repeat would
  // otherwise write the history on every step). `pendingSel` is the key not yet written (null: closed);
  // until it is written the URL's older ?sel= is not news and is ignored.
  const pendingSel = useRef<{ key: string | null } | null>(null)
  const setUrlRef = useRef(setUrl)
  setUrlRef.current = setUrl
  const selWriterRef = useRef<Debouncer<(ref: SelectedRef | null) => void> | null>(null)
  if (selWriterRef.current === null) {
    selWriterRef.current = new Debouncer((ref: SelectedRef | null) => {
      pendingSel.current = null
      setUrlRef.current(s => ({ ...s, selected: ref }))
    }, { wait: URL_WRITE_SETTLE_MS })
  }
  const selWriter = selWriterRef.current
  // Unmount keeps the user's last step; back / forward / go own the entry they return to, so a pending
  // write must not land on it.
  useEffect(() => () => selWriter.flush(), [selWriter])
  const routerForSel = useRouter()
  useEffect(() => routerForSel.history.subscribe(({ action }) => {
    if (action.type === 'BACK' || action.type === 'FORWARD' || action.type === 'GO') {
      selWriter.cancel()
      pendingSel.current = null
    }
  }), [routerForSel, selWriter])
  /** Every other URL write: the pending selection goes first, so it cannot later overwrite this update. */
  const setUrlNow = useCallback((update: (s: StreamUrlState) => StreamUrlState) => {
    selWriter.flush()
    setUrl(update)
  }, [selWriter, setUrl])

  // ---- Alt-drag split: a lane from another timeline dropped here is pinned (same lanes) or dims the rest -------
  const snapshotRef = useRef<((lane: string) => HTMLCanvasElement | null) | null>(null)
  const splitInfo = useMemo(() => (split && source ? { panel, lanesBy, source } : null), [split, source, panel, lanesBy])
  useEffect(() => {
    const el = rootRef.current
    if (!el || !split) return
    const cleanup = dropTargetForElements({
      element: el,
      canDrop: ({ source: s }) => isLaneDrag(s.data) && s.data.panel !== panel,
      onDragEnter: () => el.classList.add('split-target'),
      onDragLeave: () => el.classList.remove('split-target'),
      onDrop: ({ source: s }) => {
        el.classList.remove('split-target')
        if (isLaneDrag(s.data)) {
          const d = s.data
          setUrlNow(u => dropOnPanel(u, lanesBy, d))
        }
      },
    })
    // A re-run mid-drag (lanes or panel changed) gets no onDragLeave: drop the highlight with the old target.
    return () => { cleanup(); el.classList.remove('split-target') }
  }, [split, panel, lanesBy, setUrlNow])

  const urlSelKey = url.selected ? eventKey(url.selected) : null
  const urlSelKeyRef = useRef(urlSelKey)
  urlSelKeyRef.current = urlSelKey
  const selKey = pendingSel.current ? pendingSel.current.key : urlSelKey
  const selHit = selKey ? data.events.find(e => eventKey(e) === selKey) ?? null : null
  // ?sel= of an event that is not loaded (density mode, a shared link, back navigation): fetch that one event.
  const selQuery = useQuery({
    queryKey: ['stream', 'selected', queryId, selKey],
    enabled: !!selKey && selKey === urlSelKey && !selHit && !!query && measured && (!selected || eventKey(selected) !== selKey),
    queryFn: ({ signal }) => fetchSelectedEvent(query!, url.selected!, signal),
    staleTime: Infinity,
    retry: false,
  })
  useEffect(() => {
    if (!selKey) {
      setSelected(null)
      return
    }
    if (selHit) {
      setSelected(selHit)
      return
    }
    // Keep an event selected in this view (a find result); otherwise the fetched one, or nothing
    // (a stale panel closes on back navigation to an event that cannot be found).
    const cur = selectedRef.current
    if (cur && eventKey(cur) === selKey) return
    setSelected(selQuery.data ?? null)
  }, [selKey, selHit, selQuery.data])

  /** `unpin: false` when the caller already moved the window (a jump), so the old view is not restored. */
  const select = useCallback((e: StreamEvent | null, opts: { unpin?: boolean } = {}) => {
    setSelected(e)
    pendingSel.current = { key: e ? eventKey(e) : null }
    if (e) claimSelection(panel)
    selWriter.maybeExecute(e ? selectedRefOf(e) : null)
    // Clicking an event unpins (index.html 1857).
    if (e && resolved.live && opts.unpin !== false) setWindow(view.t0, view.t1, URL_SPAN_BOUNDS)
  }, [selWriter, panel, resolved.live, view.t0, view.t1])

  // One side panel at a time (stacked timelines): a newer selection in another panel closes this one now, and
  // drops this panel's ?sel= write if it is still waiting, so it cannot land later and reopen this panel.
  const owner = useSelectionOwner()
  const ownerSeqAtMount = useRef(streamSelectionOwner.state.seq)
  useEffect(() => {
    if (owner.seq <= ownerSeqAtMount.current || owner.panel === null || owner.panel === panel) return
    selWriter.cancel()
    const wasPending = pendingSel.current !== null
    pendingSel.current = null
    setSelected(null)
    if (wasPending || urlSelKeyRef.current) setUrlRef.current(s => (s.selected ? { ...s, selected: null } : s))
  }, [owner, panel, selWriter])

  // Keyed by the entity and a slot of the selected time: stepping within an entity reuses the fetch.
  // A busy entity (a truncated page) is fetched in narrower windows centred on the selected event, keyed
  // by the radius learned for it (ledger #19).
  const qc = useQueryClient()
  const busyTrace = useRef(new Map<string, number>())
  const traceEntity = selected?.entity ? `${selected.entity.type}\u0000${selected.entity.id}` : ''
  const selT = selected ? eventTime(selected) : 0
  const busyRadius = busyTrace.current.get(traceEntity) ?? null
  const traceSlot = busyRadius === null ? traceWindow(selT).slot : centredTraceWindow(selT, busyRadius).slot
  const traceKey = (radius: number | null, slot: number) =>
    ['stream', 'trace', selected?.entity?.type, selected?.entity?.id, lanesBy, colourBy, radius ?? 0, slot]
  // P2: like the record, the trace is asked for once stepping has settled (key repeat across entities would
  // otherwise fetch one trace per step). Within one entity and slot the key does not change, so it is not delayed.
  const traceKeyId = selected?.entity ? JSON.stringify(traceKey(busyRadius, traceSlot)) : ''
  const settledTraceKeyId = useDebounce(traceKeyId, RECORD_SETTLE_MS)
  const traceSettled = settledTraceKeyId === traceKeyId
  const traceQuery = useQuery<TraceData>({
    queryKey: traceKey(busyRadius, traceSlot),
    enabled: !!selected?.entity && traceSettled,
    queryFn: async ({ signal }) => {
      const entity = selected!.entity!
      const q: StreamQueryParams = { source: { kind: 'entity', type: entity.type, id: entity.id }, lanesBy, colourBy, hide: [], pinned: [] }
      const got: TraceFetch = await fetchTrace((from, to) => streamTimelineApi.events(q, from, to, { limit: 2000 }, signal), selT, busyRadius)
      const result: TraceData = { steps: buildTrace(got.events), truncated: got.truncated }
      if (got.radius !== busyRadius && got.radius !== null) {
        // Learned that this entity is busy: the next render keys by the radius; seed that key so it does not refetch.
        busyTrace.current.set(traceEntity, got.radius)
        qc.setQueryData(traceKey(got.radius, got.slot), result)
      }
      return result
    },
    staleTime: 60_000,
    retry: false,
  })
  const trace = selected?.entity ? traceQuery.data?.steps ?? EMPTY_TRACE : EMPTY_TRACE
  const traceTruncated = !!selected?.entity && !!traceQuery.data?.truncated
  const traceLoading = traceQuery.isLoading || (!!selected?.entity && !traceSettled && traceQuery.data === undefined)

  // M4: closing the docked panel from inside it (Esc, ×) would drop focus to <body>; give it to the canvas.
  // The overlay panel returns focus to where it came from itself.
  const refocusCanvas = useRef(false)
  const close = useCallback(() => {
    const panel = document.querySelector('[data-testid="stream-side-panel"]')
    const overlay = window.matchMedia?.(OVERLAY_PANEL_QUERY).matches ?? false
    refocusCanvas.current = !overlay && !!panel && panel.contains(document.activeElement)
    select(null)
  }, [select])
  useEffect(() => {
    if (selected || !refocusCanvas.current) return
    refocusCanvas.current = false
    stageRef.current?.querySelector<HTMLElement>('[data-testid="stream-canvas"]')?.focus()
  }, [selected])

  const remember = useCallback(() => pushView(view), [view])
  const showEvent = useCallback((e: StreamEvent) => {
    const t = eventTime(e)
    if (t < view.t0 || t >= view.t1) {
      remember()
      setWindow(t - spanMs / 2, t + spanMs / 2, URL_SPAN_BOUNDS)
      select(e, { unpin: false })
      return
    }
    select(e)
  }, [view.t0, view.t1, spanMs, remember, select])

  // ---- keyboard: ← → events, ↑ ↓ lanes, Esc closes (listener bound once, reads the latest state) ----
  const keyState = useRef({ events: data.events, selected, visible, close, showEvent })
  keyState.current = { events: data.events, selected, visible, close, showEvent }
  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => {
      // The canvas owns Shift+arrows and + / -; lane rows own Alt+arrows; popups claim Esc.
      if (ev.defaultPrevented || ev.shiftKey || ev.altKey || ev.metaKey || ev.ctrlKey) return
      if (isEditable(ev.target)) return
      // Popups, and lists with their own arrow keys (find and source suggestions, the side panel), keep their keys (ledger #23).
      if (ev.target instanceof Element && ev.target.closest('.sv-colour-menu, [role="dialog"], [role="menu"], .sv-suggest, .sv-panel')) return
      const s = keyState.current
      // Stacked timelines: a key pressed inside one panel is that panel's. From outside every panel, the panel
      // with the open selection steps; with none open, the first one does.
      const root = rootRef.current
      const inside = ev.target instanceof Element ? ev.target.closest('[data-testid="stream-timeline"]') : null
      if (inside && inside !== root) return
      if (!inside && !s.selected && (document.querySelector('[data-testid="stream-side-panel"]')
        || document.querySelector('[data-testid="stream-timeline"]') !== root)) return
      const action = keyAction(ev.key, s.events, s.selected, s.visible, ev)
      if (action === undefined || action === null) return
      if (action === 'close') {
        if (!s.selected) return
        ev.preventDefault()
        s.close()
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

  const fitSources = useMemo(() => (source ? [source] : []), [source])

  // ---- find --------------------------------------------------------------------------------------
  const [findResults, setFindResults] = useState<StreamEvent[] | null>(null)
  const [findError, setFindError] = useState<string | null>(null)
  const findSeq = useRef(0)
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
      if (mounted.current && seq === findSeq.current) setFindResults(page.events)
    } catch (e) {
      if (!mounted.current || seq !== findSeq.current) return
      setFindResults(null)
      setFindError((e as Error).message)
    }
  }
  const clearFind = useCallback(() => {
    findSeq.current++
    setFindResults(null)
  }, [])

  // ---- chips and summary -----------------------------------------------------------------------
  const setFilters = (filters: FilterChip[]) => setUrlNow(s => ({ ...s, filters }))
  // Suggestions for filter values and lane pins: this panel's source, hide chips and window. The scope (cache key)
  // leaves the window out: a live window moves every tick.
  const suggestHide = useMemo(() => url.filters.filter(isServerFilter), [url.filters])
  const suggestScope = JSON.stringify([source ? encodeSource(source) : null, suggestHide.map(encodeFilter)])
  const suggestValues = useMemo<ValueSuggest>(() => Object.assign(async (dim: FilterKey, prefix: string, signal: AbortSignal) => {
    if (!source) return []
    const values = await streamTimelineApi.values(source, suggestHide, dim, view.t0, view.t1, { prefix, limit: 20 }, signal)
    return values.map(v => ({ value: v.value, hint: short(v.count) }))
  }, { scope: suggestScope }), [source, suggestHide, suggestScope, view.t0, view.t1])
  // Header keys for the Lanes / Colour boxes: this panel's source and window. The scope holds the window to the minute,
  // so a live window (moving every tick) refetches at most once a minute; header keys do not depend on hide chips.
  // The source part alone lets the last keys stay shown while the next minute's load (never across sources).
  const headerSourceScope = JSON.stringify(source ? encodeSource(source) : null)
  const headerScope = JSON.stringify([headerSourceScope,
    Math.floor(view.t0 / HEADER_KEYS_SCOPE_MS), Math.floor(view.t1 / HEADER_KEYS_SCOPE_MS)])
  const suggestHeaderKeys = useMemo<HeaderKeySuggest>(() => Object.assign(async (text: string, signal: AbortSignal) => {
    if (!source) return []
    const r = await streamTimelineApi.headerKeys(source, view.t0, view.t1,
      text ? { q: text, limit: HEADER_KEYS_LIMIT } : { limit: HEADER_KEYS_LIMIT }, signal)
    return headerKeyOptions(r.keys)
  }, { scope: headerScope, sourceScope: headerSourceScope }), [source, headerScope, headerSourceScope, view.t0, view.t1])

  const isDimmed = useMemo(() => isDimmedBy(url.filters, lanesBy, colourBy), [url.filters, lanesBy, colourBy])
  // I3: a dim chip the client cannot judge must not look active: the toolbar says so and offers hide.
  const chipSupport = useMemo(() => {
    const m = new Map<FilterChip, DimSupport>()
    for (const c of url.filters) m.set(c, dimSupport(c, lanesBy, colourBy, data.events, url.filters))
    return m
  }, [url.filters, lanesBy, colourBy, data.events])
  // I2: the colour legend of what is in view.
  const legend = useMemo(() => (colourBy ? colourLegend(canvasLanes, view, data.bucketStep) : null), [colourBy, canvasLanes, view, data.bucketStep])
  // Spec §2: the legend's transient highlight (hover / focus, never in the URL) and the colour value under the canvas
  // pointer (a store only the legend reads). A new colour dimension drops both: the legend is keyed by it, so it
  // remounts and its unmount clears the highlight (it also clears one whose entry leaves it); the store is reset here.
  const [legendHighlight, setLegendHighlight] = useState<string | null>(null)
  const [hoverColour] = useState(() => valueStore<string | null>(null))
  useEffect(() => {
    hoverColour.set(null)
  }, [colourBy, hoverColour])
  const highlight = colourBy ? legendHighlight : null
  // Spec §3: a single-source page has no drop zone; a legend entry opens /timeline with this panel (p0) and the
  // group's panel (p1). Other params (the from/to window) are carried byte-for-byte; a real navigation, not a replace.
  const openInNewTimeline = useCallback((value: string) => {
    if (!source || !colourBy) return
    selWriter.flush()
    const loc = routerForSel.history.location
    const here: StreamUrlState = { ...parseStreamSearch(loc.search, panel), source, lanesBy, colourBy, selected: null }
    const search = applyPanelsToSearch(loc.search, [here, panelFromLegend({ source, lanesBy, dimension: colourBy, value })])
    routerForSel.history.push(`/timeline${search}`)
  }, [source, colourBy, lanesBy, panel, selWriter, routerForSel])
  const openInSplit = useCallback((value: string) => {
    if (!source || !colourBy || !onAddPanel) return
    onAddPanel(panelFromLegend({ source, lanesBy, dimension: colourBy, value }))
  }, [source, colourBy, lanesBy, onAddPanel])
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
  const summaryNow = `${Math.floor(view.t0 / summaryQuantum) * summaryQuantum}|${Math.floor(view.t1 / summaryQuantum) * summaryQuantum}`
  const summarySettled = useDebounce(summaryNow, SUMMARY_SETTLE_MS)
  const [summaryFrom, summaryTo] = (resolved.live ? summaryNow : summarySettled).split('|').map(Number)

  // The entity type the density's `unattributed` count is about: the lanes', else the colour's.
  const unattributedType = entityTypeOf(lanesBy) ?? (colourBy ? entityTypeOf(colourBy) : null)
  const empty = source !== null && grouping !== null && measured && !data.loading && !data.error && canvasLanes.length === 0
  // A locked single source opens on the shared window, which may miss every recorded message: when the first
  // settled load of a source shows nothing, Fit once (as the Fit button does). Never again for that source.
  const autoFitted = useRef<string | null>(null)
  const sourceKey = source ? encodeSource(source) : null
  const settledFirst = source !== null && grouping !== null && measured && !data.loading
  useEffect(() => {
    if (!lockSource || !source || sourceKey === null || !settledFirst || autoFitted.current === sourceKey) return
    autoFitted.current = sourceKey
    if (empty) void applyFit([source], () => mounted.current)
  }, [lockSource, source, sourceKey, settledFirst, empty])
  const dataError = data.error && !failed ? data.error.message : data.error && failed && canvasLanes.length === 0 ? data.error.message : null

  return (
    <div className="sv-root" data-testid="stream-timeline" ref={rootRef}>
      {header}
      <StreamToolbar
        source={source} lockSource={lockSource} onSource={s => setUrlNow(u => ({
          // The new source's remembered grouping or first-visit default applies, not this one's lanes and colour.
          ...u, source: s, lanesBy: null, colourBy: null, pinned: [], hidden: [], order: [], colours: {}, selected: null,
        }))}
        lanesBy={lanesBy} colourBy={colourBy}
        onLanesBy={d => {
          // Lanes and colour of different entity types are a 400: the colour gives way.
          const c = colourForLanes(d, colourBy)
          setUrlNow(u => ({ ...u, lanesBy: d, colourBy: c, pinned: [], hidden: [], order: [], colours: {} }))
          rememberGrouping({ lanesBy: d, colourBy: c })
        }}
        onColourBy={d => {
          setUrlNow(u => ({ ...u, lanesBy, colourBy: d }))
          rememberGrouping({ lanesBy, colourBy: d })
        }}
        entityTypes={entityTypes} colourEntityTypes={colourEntityTypes(entityTypes, lanesBy)} fields={fields}
        filters={url.filters} onFilters={setFilters}
        hidden={url.hidden} onUnhide={l => setUrlNow(u => ({ ...u, hidden: u.hidden.filter(x => x !== l) }))}
        onFind={find => void onFind(find)} findResults={findResults} findError={findError}
        onPickFind={e => { clearFind(); showEvent(e) }} onClearFind={clearFind}
        // One alert slot: with the window controls here, the data error goes in theirs (and wins over Fit's).
        windowControls={windowControls ? <StreamWindowControls sources={fitSources} error={dataError} /> : undefined}
        error={windowControls ? null : dataError}
        dimSupport={c => chipSupport.get(c) ?? null}
        suggestValues={suggestValues}
        suggestHeaderKeys={suggestHeaderKeys}
      />
      {colourBy && legend && (
        <HoverColourLegend key={colourBy} dimension={colourBy} entries={legend} filters={url.filters} hover={hoverColour}
          onHighlight={setLegendHighlight} onToggleDim={v => setFilters(toggleLegendChip(url.filters, colourBy, v))}
          drag={splitInfo} onOpenInNewTimeline={split ? openInSplit : openInNewTimeline}
          openDisabledReason={split && !onAddPanel ? `At most ${MAX_PANELS} timelines` : null} />
      )}
      {data.unattributed && unattributedType ? (
        <div className="sv-unattributed" role="note" data-testid="stream-unattributed">
          {short(data.unattributed)} events in the loaded range have no {unattributedType}
        </div>
      ) : null}
      <div className="sv-main" ref={mainRef}>
        <StreamLanes
          lanes={gutterLanes} laneHeight={lh} scrollTop={scrollTop} onScroll={setScrollTop} palette={colors.palette}
          onColour={(lane, c) => setUrlNow(u => {
            const colours = { ...u.colours }
            if (c) colours[lane] = c
            else delete colours[lane]
            return { ...u, colours }
          })}
          onPin={lane => setUrlNow(u => ({ ...u, pinned: u.pinned.includes(lane) ? u.pinned.filter(x => x !== lane) : [...u.pinned, lane].slice(0, 50) }))}
          onHide={lane => setUrlNow(u => ({ ...u, hidden: [...u.hidden, lane] }))}
          onReorder={(lane, before) => setUrlNow(u => {
            // Only the lanes that had to move are stored (the rest keep the automatic order, which is not URL state).
            const target = moveLane(visible, lane, before === '__other__' ? null : before)
            const order = minimalManualOrder(target, manual =>
              capLanes(orderLanes(laneTotals, { pinned: u.pinned, hidden: u.hidden, order: manual }, auto)).visible)
            return { ...u, order }
          })}
          onRetry={data.retry}
          lanesBy={lanesBy} pinned={url.pinned} suggestValues={suggestValues}
          split={splitInfo} snapshot={lane => snapshotRef.current?.(lane) ?? null}
        />
        <div ref={stageRef} className="sv-stage" data-stale={data.stale ? 'true' : undefined} aria-busy={data.stale || undefined}
          style={{ flex: 1, minWidth: 0, position: 'relative', display: 'flex' }}>
          <StreamCanvas
            lanes={canvasLanes} view={view} live={resolved.live} stepSeconds={data.bucketStep} laneHeight={lh} scrollTop={scrollTop}
            limits={LIMITS} compact={false} selectedKey={selected ? eventKey(selected) : null} trace={trace}
            isDimmed={isDimmed} colourOfValue={colourOfValue} colourBy={colourBy} highlight={highlight} onHoverColour={hoverColour.set}
            onView={onView} onSelect={select} panelId={stacked ? panel : undefined} snapshotRef={snapshotRef}
          />
          {source === null && <div className="sv-empty">Choose one or more recorded topics to begin.</div>}
          {source !== null && !grouping && <div className="sv-empty">Choosing lanes…</div>}
          {empty && <div className="sv-empty">No events in this range. Zoom out or press Fit.</div>}
        </div>
        {selected && source && (
          <StreamSidePanel
            event={selected} source={source} trace={trace} traceLoading={traceLoading} traceTruncated={traceTruncated}
            width={shownPanelWidth} onWidth={setPanelWidth} onClose={close} focusOnOpen={overlayPanel}
            filters={url.filters}
            onAddChip={chip => setFilters([...url.filters.filter(c => !(c.key === chip.key && c.value === chip.value)), chip])}
            onToggleChip={chip => setFilters(toggleValueChip(url.filters, chip))}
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
      {/* M5: stepping with the arrows is announced. */}
      <div className="sv-sr-only" aria-live="polite" aria-atomic="true" data-testid="stream-announce">
        {selected ? `${selected.lane}, ${selected.topic} partition ${selected.partition} offset ${selected.offset}, ${clock(eventTime(selected), 'milli')}` : ''}
      </div>
      <footer className="sv-footer">
        <span>{data.visibleTotal.toLocaleString()} events in view · {data.eventsMode ? 'events' : `density, ${data.bucketStep} s buckets`}
          {data.stale && <span data-testid="stream-stale"> · loading…</span>}
          {resolved.live && (data.connected ? ' · live' : ' · reconnecting…')}</span>
        <span className="hints"><kbd>drag</kbd> pan <kbd>shift</kbd> <kbd>drag</kbd> zoom to a range <kbd>scroll</kbd> zoom
          {' '}<kbd>click</kbd> inspect <kbd>←</kbd><kbd>→</kbd> events <kbd>↑</kbd><kbd>↓</kbd> lanes <kbd>Esc</kbd> close</span>
      </footer>
    </div>
  )
}
