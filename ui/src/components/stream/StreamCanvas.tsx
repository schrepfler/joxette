// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React component over server data; drag pans and shift-drag selects a range.
import { useCallback, useEffect, useId, useMemo, useRef, useState, type MutableRefObject } from 'react'
import { NONE_LANE, type DensityBucket, type StreamEvent } from '../../api/streamTimeline'
import { setHover as setSharedHover, streamHoverStore } from '../../stores/streamHover'
import {
  AXIS_H, eventKey, eventTime, msPerPx, nearestEvent, panView, timeAt, wheelFactor, xAt, zoomView,
  type SpanLimits, type TraceStep, type View,
} from './streamLayout'
import {
  clock, drawAxis, drawBrush, drawCrosshair, drawLaneDensity, drawLaneMarkers, drawLaneMessage, drawSelection, drawTrace,
  duration, readStreamColors, sharesOf, type DrawLane, type Size, type StreamColors,
} from './streamDraw'

/** `data-dimmed-keys` lists the faded events only up to this many. */
const MAX_DIMMED_KEYS = 200

export interface CanvasLane {
  key: string
  label: string
  colour: string
  mode: 'density' | 'events'
  buckets: DensityBucket[]
  events: StreamEvent[]
  /** An inline note drawn in the lane ("not recording", "could not load"). */
  message: string | null
  /** `warn` for "not recording" / "removed", `error` for a load failure. */
  messageTone: 'warn' | 'error'
}

export interface StreamCanvasProps {
  lanes: CanvasLane[]
  view: View
  live: boolean
  stepSeconds: number
  laneHeight: number
  scrollTop: number
  limits: SpanLimits
  compact: boolean
  selectedKey: string | null
  trace: TraceStep[]
  isDimmed: (e: StreamEvent) => boolean
  colourOfValue: (value: string) => string
  /** The editor preview: per event, a hollow (miss) or outlined (conflict) mark. */
  markOf?: (e: StreamEvent) => 'hollow' | 'outline' | null
  /** The colour dimension, named in the tooltip with the value (colour is never the only cue). */
  colourBy?: string | null
  /** The legend's highlighted colour value (hover or focus): other colour values are drawn faded. Exposed as `data-highlight`. */
  highlight?: string | null
  /** The colour value of the event under the pointer (null off an event), for the legend. Reported only with `colourBy`. */
  onHoverColour?: (value: string | null) => void
  onView: (v: View, how: { remember: boolean; unpin: boolean }) => void
  onSelect: (e: StreamEvent | null) => void
  /** A stacked panel's index: its hover time is shared, and other panels' hover draws a crosshair here. */
  panelId?: number
  /** Filled with a function that copies a lane's strip for the Alt-drag preview (null when out of view). */
  snapshotRef?: MutableRefObject<((lane: string) => HTMLCanvasElement | null) | null>
}

/** The Alt-drag preview's lane bitmap is at most this size, in CSS px. */
const PREVIEW_MAX_W = 480
const PREVIEW_MAX_H = 64

interface Press { x: number; y: number; view: View; shift: boolean; dragging: boolean }

const readMono = () => getComputedStyle(document.documentElement).getPropertyValue('--font-mono').trim() || 'ui-monospace, monospace'

/** Keyboard zoom factor and pan fraction (StreamView has no canvas keys; these mirror its wheel and drag). */
const KEY_ZOOM = 0.5
const KEY_PAN = 0.1

const sameView = (a: View, b: View) => a.t0 === b.t0 && a.t1 === b.t1

export function StreamCanvas(props: StreamCanvasProps) {
  const stageRef = useRef<HTMLDivElement>(null)
  const baseRef = useRef<HTMLCanvasElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const tipRef = useRef<HTMLDivElement>(null)
  const tipId = useId()
  const [size, setSize] = useState<Size>({ w: 0, h: 0, dpr: 1 })
  const [theme, setTheme] = useState<{ colors: StreamColors; mono: string }>(() => ({ colors: readStreamColors(), mono: readMono() }))
  const { colors, mono } = theme
  const [hover, setHover] = useState<{ x: number; y: number } | null>(null)
  const [brush, setBrush] = useState<{ x0: number; x1: number } | null>(null)
  const [over, setOverState] = useState(false)
  const press = useRef<Press | null>(null)
  /** Another stacked panel's hover, kept out of React state: a pointer move there redraws only this overlay. */
  const sharedRef = useRef(streamHoverStore.state)

  // Everything the frame loop reads lives in refs, so a parent render never restarts the loop.
  const propsRef = useRef(props)
  propsRef.current = props
  const sizeRef = useRef(size)
  sizeRef.current = size
  const themeRef = useRef(theme)
  themeRef.current = theme
  const overRef = useRef(false)
  const drawnView = useRef<View>(props.view)
  const lastLive = useRef(false)
  const lastSpan = useRef(props.view.t1 - props.view.t0)
  const baseDirty = useRef(true)
  /** Per-lane density scale for the live hysteresis (index.html 1060-1063). */
  const scales = useRef(new Map<string, { scale: number; stepMs: number }>())
  const laneIndex = useMemo(() => new Map(props.lanes.map((l, i) => [l.key, i])), [props.lanes])
  const laneIndexRef = useRef(laneIndex)
  laneIndexRef.current = laneIndex
  /** The colour value last reported through onHoverColour: a pointer move reports only a change. */
  const hoverColourRef = useRef<string | null>(null)
  const reportHoverColour = (value: string | null) => {
    if (hoverColourRef.current === value) return
    hoverColourRef.current = value
    propsRef.current.onHoverColour?.(value)
  }
  // A removed canvas must not leave its last hover colour marked in the legend.
  useEffect(() => () => {
    if (hoverColourRef.current !== null) propsRef.current.onHoverColour?.(null)
  }, [])

  const setOver = useCallback((v: boolean) => {
    overRef.current = v
    setOverState(v)
  }, [])

  // The Alt-drag preview's lane bitmap, from the base canvas (backing store in device pixels, see below).
  // Registered every render: the closure reads the current props and size.
  useEffect(() => {
    const ref = props.snapshotRef
    if (!ref) return
    ref.current = (laneKey: string) => {
      const base = baseRef.current
      const i = props.lanes.findIndex(l => l.key === laneKey)
      if (!base || i < 0 || size.w === 0) return null
      const top = AXIS_H + i * props.laneHeight - props.scrollTop
      if (top < AXIS_H || top + props.laneHeight > size.h) return null   // (partly) scrolled out of view
      const cssW = Math.min(PREVIEW_MAX_W, size.w)
      const cssH = Math.min(PREVIEW_MAX_H, props.laneHeight)
      const out = document.createElement('canvas')
      out.width = Math.round(cssW * size.dpr)
      out.height = Math.round(cssH * size.dpr)
      out.style.width = `${cssW}px`
      out.style.height = `${cssH}px`
      const ctx = out.getContext('2d')
      if (!ctx) return null
      try {
        ctx.drawImage(base, 0, top * size.dpr, size.w * size.dpr, props.laneHeight * size.dpr, 0, 0, out.width, out.height)
      } catch {
        return null
      }
      return out
    }
    return () => { ref.current = null }
  })

  // index.html 938-949: canvas size follows the stage; backing store in device pixels.
  // ResizeObserver does not fire when only the device pixel ratio changes (window dragged to
  // another screen, browser zoom), so a resolution media query re-measures too.
  useEffect(() => {
    const stage = stageRef.current
    if (!stage) return
    const measure = () => {
      const box = stage.getBoundingClientRect()
      const dpr = window.devicePixelRatio || 1
      setSize(prev => {
        const next = { w: Math.max(50, Math.floor(box.width)), h: Math.max(50, Math.floor(box.height)), dpr }
        return prev.w === next.w && prev.h === next.h && prev.dpr === next.dpr ? prev : next
      })
    }
    measure()
    const ro = new ResizeObserver(measure)
    ro.observe(stage)
    let mq: MediaQueryList | undefined
    const onDpr = () => {
      measure()
      watchDpr()
    }
    const watchDpr = () => {
      mq?.removeEventListener?.('change', onDpr)
      mq = window.matchMedia?.(`(resolution: ${window.devicePixelRatio || 1}dppx)`)
      mq?.addEventListener?.('change', onDpr)
    }
    watchDpr()
    return () => {
      ro.disconnect()
      mq?.removeEventListener?.('change', onDpr)
    }
  }, [])

  // Theme: re-read token colours when <html> class / data-theme or the OS scheme changes.
  useEffect(() => {
    const reread = () => setTheme({ colors: readStreamColors(), mono: readMono() })
    const mo = new MutationObserver(reread)
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'data-theme'] })
    const mq = window.matchMedia?.('(prefers-color-scheme: dark)')
    mq?.addEventListener?.('change', reread)
    return () => {
      mo.disconnect()
      mq?.removeEventListener?.('change', reread)
    }
  }, [])

  useEffect(() => {
    const base = baseRef.current
    const overlay = overlayRef.current
    for (const c of [base, overlay]) {
      if (!c) continue
      c.width = Math.round(size.w * size.dpr)
      c.height = Math.round(size.h * size.dpr)
    }
    // The base layer is opaque (index.html 686): the browser need not blend it with the page.
    base?.getContext('2d', { alpha: false })?.setTransform(size.dpr, 0, 0, size.dpr, 0, 0)
    overlay?.getContext('2d')?.setTransform(size.dpr, 0, 0, size.dpr, 0, 0)
    baseDirty.current = true
  }, [size])

  /**
   * The view to draw. Not live: the prop. Live (index.html 3061-3071, 888-905, 874-883):
   * - live just switched on: the clock (StreamView `setLive`);
   * - held (pointer over the stage): the drawn view; a span change (wheel zoom) keeps its right edge;
   * - otherwise: the clock, advancing in whole device pixels.
   * While live only the prop's span counts, never its position: the parent recomputes
   * `now - span` on every render, which must not move a held view.
   */
  const computeView = (): View => {
    const p = propsRef.current
    const s = sizeRef.current
    const span = p.view.t1 - p.view.t0
    if (!p.live) {
      lastLive.current = false
      lastSpan.current = span
      return p.view
    }
    const spanChanged = Math.abs(span - lastSpan.current) > 0.5
    lastSpan.current = span
    if (lastLive.current && overRef.current) {
      const d = drawnView.current
      return spanChanged ? { t0: d.t1 - span, t1: d.t1 } : d
    }
    lastLive.current = true
    const pixel = span / Math.max(1, Math.round(s.w * s.dpr))
    const t0 = Math.floor((Date.now() - span) / pixel) * pixel
    return { t0, t1: t0 + span }
  }

  // ---- base layer (index.html 987-1140) ----------------------------------------------------
  const drawBase = (view: View) => {
    const canvas = baseRef.current
    const p = propsRef.current
    if (canvas) {
      canvas.dataset.viewFrom = String(Math.round(view.t0))
      canvas.dataset.viewTo = String(Math.round(view.t1))
      // The legend highlight being drawn, for tests (spec §5: checked through draw state, not pixels).
      if (p.highlight != null) canvas.dataset.highlight = p.highlight
      else delete canvas.dataset.highlight
    }
    const ctx = canvas?.getContext('2d', { alpha: false })
    const size = sizeRef.current
    const { colors, mono } = themeRef.current
    if (!ctx || size.w === 0) return
    ctx.fillStyle = colors.bg
    ctx.fillRect(0, 0, size.w, size.h)
    drawAxis(ctx, view, size, colors, `11px ${mono}`)
    ctx.save()
    ctx.beginPath()
    ctx.rect(0, AXIS_H, size.w, size.h - AXIS_H)
    ctx.clip()
    ctx.font = `10px ${mono}`
    const stepMs = p.stepSeconds * 1000
    // One scratch lane, reused for every row.
    const scratch: DrawLane = {
      top: 0, height: p.laneHeight, colour: '', buckets: [], events: [], isDimmed: p.isDimmed, highlight: p.highlight ?? null,
      markOf: p.markOf, markColour: colors.text,
      colourOf: v => (v === null ? scratch.colour : p.colourOfValue(v)),
    }
    for (let i = 0; i < p.lanes.length; i++) {
      const lane = p.lanes[i]
      const top = AXIS_H + i * p.laneHeight - p.scrollTop
      if (top + p.laneHeight <= AXIS_H || top >= size.h) continue
      ctx.fillStyle = colors.grid
      ctx.fillRect(0, top + p.laneHeight - 1, size.w, 1)
      scratch.top = top
      scratch.colour = lane.colour
      scratch.buckets = lane.buckets
      scratch.events = lane.events
      if (lane.mode === 'events') {
        drawLaneMarkers(ctx, scratch, view, size)
      } else {
        const prev = scales.current.get(lane.key)
        const scale = drawLaneDensity(ctx, scratch, view, size, stepMs, colors, p.compact,
          p.live && prev && prev.stepMs === stepMs ? prev.scale : null)
        scales.current.set(lane.key, { scale, stepMs })
      }
      if (lane.message) drawLaneMessage(ctx, scratch, size, lane.message, lane.messageTone === 'warn' ? colors.warn : colors.error)
    }
    // index.html 1167-1172: only steps whose lane is on screen.
    const centreOf = (lane: string): number | null => {
      const i = laneIndexRef.current.get(lane)
      if (i === undefined) return null
      const y = AXIS_H + i * p.laneHeight - p.scrollTop + p.laneHeight / 2
      return y < AXIS_H || y > size.h ? null : y
    }
    if (p.trace.length > 1) {
      const points: { x: number; y: number }[] = []
      for (const s of p.trace) {
        const y = centreOf(s.event.lane)
        if (y !== null) points.push({ x: xAt(s.t, view, size.w), y })
      }
      drawTrace(ctx, points, colors)
    }
    if (p.selectedKey) {
      for (const lane of p.lanes) {
        if (lane.mode !== 'events') continue
        const e = lane.events.find(ev => eventKey(ev) === p.selectedKey)
        const y = e ? centreOf(lane.key) : null
        if (e && y !== null) drawSelection(ctx, xAt(eventTime(e), view, size.w), y, colors)
      }
    }
    ctx.restore()
  }

  // ---- overlay (index.html 1154-1162, 1189-1204, 1206-1284) ------------------------------------
  const laneAt = useCallback((y: number) => {
    const p = propsRef.current
    if (y < AXIS_H) return -1
    const i = Math.floor((y - AXIS_H + p.scrollTop) / p.laneHeight)
    return i >= 0 && i < p.lanes.length ? i : -1
  }, [])

  const pickAt = useCallback((x: number, y: number): StreamEvent | null => {
    const p = propsRef.current
    const i = laneAt(y)
    if (i < 0 || p.lanes[i].mode !== 'events') return null
    const view = drawnView.current
    return nearestEvent(p.lanes[i].events, timeAt(x, view, size.w), 6 * msPerPx(view, size.w))
  }, [laneAt, size.w])

  const drawOverlay = useCallback(() => {
    const octx = overlayRef.current?.getContext('2d')
    const tip = tipRef.current
    const view = drawnView.current
    if (octx) {
      octx.clearRect(0, 0, size.w, size.h)
      if (brush) drawBrush(octx, brush.x0, brush.x1, view, size, colors, `11.5px ${mono}`)
      if (hover && !press.current?.dragging) drawCrosshair(octx, hover.x, size, colors)
      const panelId = propsRef.current.panelId
      const shared = sharedRef.current
      if (!hover && panelId !== undefined && shared.t !== null && shared.panel !== panelId) {
        const x = xAt(shared.t, view, size.w)
        if (x >= 0 && x <= size.w) drawCrosshair(octx, x, size, colors)
      }
    }
    if (!tip) return
    const i = hover ? laneAt(hover.y) : -1
    if (!hover || i < 0 || press.current?.dragging) {
      tip.style.display = 'none'
      return
    }
    const p = propsRef.current
    const lane = p.lanes[i]
    let text: string | null
    if (lane.mode === 'events') {
      const e = pickAt(hover.x, hover.y)
      text = e ? `${lane.label} · ${clock(eventTime(e), 'milli')}${e.messageType ? ` · ${e.messageType}` : ''}`
        + (p.colourBy ? ` · ${p.colourBy}: ${e.colour ?? NONE_LANE}` : '') : null
    } else {
      const stepMs = p.stepSeconds * 1000
      const t = timeAt(hover.x, view, size.w)
      const b = lane.buckets.find(x => t >= x.t && t < x.t + stepMs)
      const at = `${lane.label} · ${clock(t, msPerPx(view, size.w) >= 1000 ? 'second' : 'milli')}`
      // A missing bucket is a gap (not loaded), not zero: say nothing about a count.
      const top = p.colourBy && b
        ? [...sharesOf(b)].sort((x, y) => y[1] - x[1]).slice(0, 3).map(([v, n]) => ` · ${v} ${n}`).join('')
        : ''
      text = b ? `${at} · ${b.count} events in ${duration(stepMs)}${top}` : at
    }
    if (!text) {
      tip.style.display = 'none'
      return
    }
    tip.textContent = text
    tip.style.display = 'block'
    const y = Math.max(AXIS_H + 2, hover.y - 34)
    tip.style.transform = hover.x > size.w * 0.6
      ? `translate(${hover.x - 12}px, ${y}px) translateX(-100%)`
      : `translate(${hover.x + 12}px, ${y}px)`
  }, [brush, colors, hover, laneAt, mono, pickAt, size])

  const overlayFn = useRef(drawOverlay)
  overlayFn.current = drawOverlay

  // Stacked panels: another panel's hover redraws this overlay from the store subscription (no render).
  // A removed or collapsed panel leaves no crosshair behind in the others.
  useEffect(() => {
    const panelId = props.panelId
    if (panelId === undefined) return
    sharedRef.current = streamHoverStore.state
    const sub = streamHoverStore.subscribe(() => {
      const prev = sharedRef.current
      const next = streamHoverStore.state
      sharedRef.current = next
      if (next !== prev && (next.panel !== panelId || prev.panel !== panelId)) overlayFn.current()
    })
    return () => {
      sub.unsubscribe()
      if (streamHoverStore.state.panel === panelId) setSharedHover(panelId, null)
    }
  }, [props.panelId])

  /**
   * index.html 3061-3083: one frame. The base layer is redrawn only when its inputs changed
   * or the (pixel-snapped) view moved; most live frames on a long span draw nothing.
   */
  const frameRef = useRef(() => {})
  frameRef.current = () => {
    const view = computeView()
    if (!baseDirty.current && sameView(view, drawnView.current)) return
    baseDirty.current = false
    drawnView.current = view
    drawBase(view)
    overlayFn.current()
  }

  // The events drawn faded by dim chips, for tests: how many, and their keys while there are few. Only when the lanes or
  // the dim predicate change, not per frame.
  useEffect(() => {
    const canvas = baseRef.current
    if (!canvas) return
    const dimmed: string[] = []
    for (const lane of props.lanes) if (lane.mode === 'events') for (const e of lane.events) if (props.isDimmed(e)) dimmed.push(eventKey(e))
    canvas.dataset.dimmed = String(dimmed.length)
    if (dimmed.length <= MAX_DIMMED_KEYS) canvas.dataset.dimmedKeys = dimmed.sort().join(' ')
    else delete canvas.dataset.dimmedKeys
  }, [props.lanes, props.isDimmed])

  // Inputs other than the view: mark the base dirty and draw once.
  useEffect(() => {
    baseDirty.current = true
    frameRef.current()
  }, [props.lanes, props.stepSeconds, props.laneHeight, props.scrollTop, props.compact, props.selectedKey, props.trace,
    props.isDimmed, props.colourOfValue, props.highlight, theme, size])

  // The view and live: draw only if the resulting view moved (a held live view ignores the prop's position).
  useEffect(() => {
    frameRef.current()
  }, [props.view.t0, props.view.t1, props.live])

  // While live and not held, follow the clock. Depends only on live and the hold.
  useEffect(() => {
    if (!props.live || over) return
    frameRef.current()
    let raf = 0
    const tick = () => {
      frameRef.current()
      raf = requestAnimationFrame(tick)
    }
    raf = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(raf)
  }, [props.live, over])

  // Overlay only (hover, brush): the base layer is not redrawn for a pointer move.
  useEffect(() => {
    drawOverlay()
  }, [drawOverlay])

  // ---- pointer and wheel (index.html 1820-1876) ------------------------------------------------
  const at = (e: { clientX: number; clientY: number }) => {
    const box = baseRef.current!.getBoundingClientRect()
    return { x: e.clientX - box.left, y: e.clientY - box.top }
  }

  /** Zoom by `factor`: around `x`, or, while live, keeping the right edge and staying live (index.html 874-883). */
  const zoomBy = (factor: number, x: number, remember: boolean) => {
    const p = propsRef.current
    const view = drawnView.current
    const w = sizeRef.current.w
    if (p.live) {
      const z = zoomView(view, factor, w, w, p.limits)
      p.onView({ t0: view.t1 - (z.t1 - z.t0), t1: view.t1 }, { remember: false, unpin: false })
    } else {
      p.onView(zoomView(view, factor, x, w, p.limits), { remember, unpin: remember })
    }
  }
  const zoomRef = useRef(zoomBy)
  zoomRef.current = zoomBy

  useEffect(() => {
    const canvas = baseRef.current
    if (!canvas) return
    // Wheel and trackpad pinch (ctrlKey + deltaY) zoom around the cursor; horizontal scroll pans.
    const onWheel = (e: WheelEvent) => {
      e.preventDefault()
      const box = canvas.getBoundingClientRect()
      if (Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
        const p = propsRef.current
        p.onView(panView(drawnView.current, e.deltaX, sizeRef.current.w), { remember: false, unpin: true })
        return
      }
      zoomRef.current(wheelFactor(e.deltaY), e.clientX - box.left, false)
    }
    canvas.addEventListener('wheel', onWheel, { passive: false })
    return () => canvas.removeEventListener('wheel', onWheel)
  }, [])

  const onPointerDown = (e: React.PointerEvent<HTMLCanvasElement>) => {
    if (e.button !== 0 || e.ctrlKey) return
    const { x, y } = at(e)
    press.current = { x, y, view: drawnView.current, shift: e.shiftKey, dragging: false }
    try {
      e.currentTarget.setPointerCapture(e.pointerId)
    } catch {
      // pointer already gone
    }
  }

  const onPointerMove = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const point = at(e)
    setHover(point)
    const panelId = propsRef.current.panelId
    if (panelId !== undefined) setSharedHover(panelId, timeAt(point.x, drawnView.current, sizeRef.current.w))
    // Spec §2: the legend marks the entry of the event under the pointer.
    if (propsRef.current.colourBy && !press.current?.dragging) {
      const ev = pickAt(point.x, point.y)
      reportHoverColour(ev ? ev.colour ?? NONE_LANE : null)
    }
    const pr = press.current
    if (!pr) return
    if (!pr.dragging && Math.abs(point.x - pr.x) <= 3) return
    pr.dragging = true
    if (pr.shift) {
      setBrush({ x0: pr.x, x1: Math.max(0, Math.min(size.w, point.x)) })
    } else {
      // Only a real drag is user intent: it unpins a live view (index.html 1842).
      propsRef.current.onView(panView(pr.view, pr.x - point.x, size.w), { remember: false, unpin: true })
    }
  }

  const onPointerUp = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const pr = press.current
    press.current = null
    setBrush(null)
    if (!pr) return
    const p = propsRef.current
    const point = at(e)
    if (!pr.dragging) {
      // index.html 1863-1866: a click selects in an events lane; the axis and density lanes ignore it.
      const i = laneAt(point.y)
      if (i >= 0 && p.lanes[i].mode === 'events') p.onSelect(pickAt(point.x, point.y))
      return
    }
    if (pr.shift) {
      const view = drawnView.current
      const x1Clamped = Math.max(0, Math.min(size.w, point.x))
      const x0 = Math.min(pr.x, x1Clamped)
      const x1 = Math.max(pr.x, x1Clamped)
      if (x1 - x0 >= 4) p.onView({ t0: timeAt(x0, view, size.w), t1: timeAt(x1, view, size.w) }, { remember: true, unpin: true })
    }
  }

  const onDoubleClick = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const { x, y } = at(e)
    const i = laneAt(y)
    if (i >= 0 && propsRef.current.lanes[i].mode === 'events') return
    zoomBy(0.2, x, true)
  }

  /**
   * Keyboard on the focused canvas: + / - zoom (around the centre, or the right edge while
   * live, which stays live), Shift+← / Shift+→ pan by a tenth (unpins, like a drag).
   * Plain arrows and Esc are left to the page, which steps the selection.
   */
  const onKeyDown = (e: React.KeyboardEvent<HTMLCanvasElement>) => {
    if (e.key === '+' || e.key === '=' || e.key === '-' || e.key === '_') {
      e.preventDefault()
      zoomBy(e.key === '-' || e.key === '_' ? 1 / KEY_ZOOM : KEY_ZOOM, size.w / 2, false)
    } else if (e.shiftKey && (e.key === 'ArrowLeft' || e.key === 'ArrowRight')) {
      e.preventDefault()
      const dx = (e.key === 'ArrowLeft' ? -1 : 1) * size.w * KEY_PAN
      propsRef.current.onView(panView(drawnView.current, dx, size.w), { remember: false, unpin: true })
    }
  }

  const modes = new Set(props.lanes.map(l => l.mode))
  const mode = modes.size === 0 ? 'density' : modes.size === 1 ? [...modes][0] : 'mixed'
  const span = props.view.t1 - props.view.t0
  const label = Number.isFinite(span) && span > 0
    ? `${props.lanes.length} lane${props.lanes.length === 1 ? '' : 's'}, ${duration(span)}`
      + (props.live ? ', live up to now' : ` from ${new Date(props.view.t0).toLocaleString()} to ${new Date(props.view.t1).toLocaleString()}`)
      + '. Drag to pan, shift-drag to zoom to a range, wheel or + and - to zoom, click an event to select it.'
    : 'Timeline of events per lane'

  return (
    <div ref={stageRef} className="sv-stage"
      onPointerEnter={() => setOver(true)}
      onPointerMove={() => { if (!overRef.current) setOver(true) }}
      onPointerLeave={() => {
        setOver(false)
        setHover(null)
        reportHoverColour(null)
        if (props.panelId !== undefined) setSharedHover(props.panelId, null)
      }}>
      <canvas
        ref={baseRef}
        className="sv-canvas"
        role="application"
        aria-roledescription="timeline"
        tabIndex={0}
        aria-label={label}
        aria-describedby={tipId}
        data-testid="stream-canvas"
        data-step={String(props.stepSeconds)}
        data-mode={mode}
        data-lane-height={String(props.laneHeight)}
        data-lanes={String(props.lanes.length)}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onPointerCancel={() => { press.current = null; setBrush(null) }}
        onDoubleClick={onDoubleClick}
        onKeyDown={onKeyDown}
      />
      <canvas ref={overlayRef} className="sv-canvas sv-overlay" aria-hidden="true" />
      <div ref={tipRef} id={tipId} className="sv-tip" role="tooltip" />
    </div>
  )
}
