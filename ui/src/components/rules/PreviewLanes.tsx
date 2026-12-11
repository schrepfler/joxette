import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import type { StreamEvent } from '../../api/streamTimeline'
import { fmtCount, MISS, type MessageView, type PreviewLane } from '../../lib/previewModel'
import { ABS_MAX_SPAN_MS, ABS_MIN_SPAN_MS } from '../../stores/timeWindow'
import { StreamCanvas, type CanvasLane } from '../stream/StreamCanvas'
import { StreamLanes, type GutterLane } from '../stream/StreamLanes'
import { ColourLegend } from '../stream/StreamLegend'
import { colourIndex, readStreamColors, type StreamColors } from '../stream/streamDraw'
import type { View } from '../stream/streamLayout'
import { colourLegend } from '../stream/streamView'
import '../stream/stream.css'
import './rules.css'

const LANE_HEIGHT = 36
const LIMITS = { minMs: ABS_MIN_SPAN_MS, maxMs: ABS_MAX_SPAN_MS }
/** Quiet time after the last pan or zoom before the view is sampled. */
export const SETTLE_MS = 600
const CARD_W = 440
const CARD_GAP = 12
const plural = (n: number, one: string, many: string) => `${fmtCount(n)} ${n === 1 ? one : many}`

/** The sample's own span (spec 7.5: the view is the sample, not the global window). */
export function sampleView(lanes: PreviewLane[]): View {
  let min = Infinity
  let max = -Infinity
  for (const l of lanes) for (const e of l.events) {
    const t = Date.parse(e.timestamp)
    if (!Number.isFinite(t)) continue
    if (t < min) min = t
    if (t > max) max = t
  }
  if (!Number.isFinite(min)) {
    const now = Date.now()
    return { t0: now - 60_000, t1: now }
  }
  const pad = Math.max(1000, (max - min) * 0.02)
  return { t0: min - pad, t1: max + pad }
}

/** Spec 7.5: "marketSet · 412 matched · 23 uncovered · 2 conflicts" (zero uncovered / conflicts omitted). */
export function hitsLaneCaption(l: PreviewLane): string {
  const parts = [l.label, `${fmtCount(l.matched)} matched`]
  if (l.uncovered > 0) parts.push(`${fmtCount(l.uncovered)} uncovered`)
  if (l.conflicts > 0) parts.push(plural(l.conflicts, 'conflict', 'conflicts'))
  return parts.join(' · ')
}

/** A deciding-matcher lane: "marketSet · 458 messages · 2 conflicts", "No fixture id · 12 messages". */
export function matcherLaneCaption(l: PreviewLane): string {
  const parts = [l.label, plural(l.total, 'message', 'messages')]
  if (l.conflicts > 0) parts.push(plural(l.conflicts, 'conflict', 'conflicts'))
  return parts.join(' · ')
}

/** Messages of the lane whose stored ids don't include the draft's id (compare ran for them, and some id was stored). */
export function storedElsewhere(l: PreviewLane, views: MessageView[]): number {
  const keys = new Set(l.events.map(e => `${e.partition}:${e.offset}`))
  return views.filter(v => keys.has(v.key) && v.storedIds != null && v.storedIds.length > 0
    && (v.draftId == null || !v.storedIds.includes(v.draftId))).length
}

/**
 * Spec 7.6: the lane, its message count and, when compare ran (`compared`: status ok), "3 messages had another id stored". A
 * compare that did not run says nothing here (never "0"); the caller states why once.
 */
export function entityLaneCaption(l: PreviewLane, views: MessageView[], compared: boolean): string {
  const parts = [l.label, plural(l.total, 'message', 'messages')]
  // The "No <type> id" lane holds the draft's misses: a stored id there is a loss, which the messages table marks.
  const other = compared && (l.entityId != null || l.isOther) ? storedElsewhere(l, views) : 0
  if (other > 0) parts.push(`${plural(other, 'message', 'messages')} had another id stored`)
  return parts.join(' · ')
}

/**
 * Spec 7.5/7.6: the stream timeline's canvas, gutter and legend over synthesized events. Pin and hide are local; the
 * canvas is aria-hidden (the coverage and messages tables are the accessible path).
 */
/** What the mark shapes mean in this preview; `outline` only where conflicts exist. */
export interface MarkKey { plain: string; hollow: string; outline?: string }

/** The legend's key to the mark shapes, drawn like the canvas draws them (streamDraw drawLaneMarkers). */
export function MarkShapeKey({ marks }: { marks: MarkKey }) {
  const svg = (children: ReactNode) => <svg width="10" height="14" viewBox="0 0 10 14" aria-hidden="true">{children}</svg>
  return (
    <div className="re-mark-key" aria-label="Mark shapes">
      <span>{svg(<rect x="4" y="2" width="2" height="10" fill="currentColor" />)}{marks.plain}</span>
      <span>{svg(<rect x="3.5" y="2.5" width="3" height="9" fill="none" stroke="currentColor" />)}{marks.hollow}</span>
      {marks.outline && (
        <span>{svg(<><rect x="4" y="3" width="2" height="8" fill="currentColor" /><rect x="1.5" y="0.5" width="7" height="13" fill="none" stroke="currentColor" /></>)}{marks.outline}</span>
      )}
    </div>
  )
}

/** A preview colour value's colour, as the lanes and the legend draw it (misses in the warning colour). */
export function previewColour(value: string, colors: Pick<StreamColors, 'palette' | 'warn'>): string {
  return value === MISS ? colors.warn : colors.palette[colourIndex(value, colors.palette.length)]
}

/** Where the card goes: right of and below the click, kept inside the lanes' width. */
export function cardLeft(x: number, width: number): number {
  return Math.max(0, Math.min(x + CARD_GAP, width - CARD_W))
}

export function PreviewLanes({ topic, lanes, caption, selectedKey, onSelect, markOf, marks, card, legendLabel, ariaLabel, fixedView = null, onViewSettled }: {
  topic: string
  lanes: PreviewLane[]
  caption(l: PreviewLane): string
  /** `<partition>:<offset>` of the selected message. */
  selectedKey: string | null
  onSelect(key: string | null): void
  markOf: (e: StreamEvent) => 'hollow' | 'outline' | null
  marks: MarkKey
  /** A clicked mark's floating message card (PreviewContext.messageCard). */
  card?(key: string, onClose: () => void): ReactNode
  legendLabel: string
  ariaLabel: string
  /** The view to show for this sample (a window sample: its window); null: the sample's own span. */
  fixedView?: View | null
  /** Called once panning or zooming has stopped for {@link SETTLE_MS}: the editor samples that view. */
  onViewSettled?(view: View): void
}) {
  const colors = useMemo(() => readStreamColors(), [])
  const span = fixedView ?? sampleView(lanes)
  const spanKey = `${span.t0}:${span.t1}`
  const [view, setView] = useState<View>(span)
  // A new sample resets the view (adjusted during render, not in an effect, so the old view is never drawn).
  const [viewFor, setViewFor] = useState(spanKey)
  if (viewFor !== spanKey) {
    setViewFor(spanKey)
    setView(span)
  }
  const [scrollTop, setScrollTop] = useState(0)
  const [pinned, setPinned] = useState<string[]>([])
  const [hidden, setHidden] = useState<string[]>([])
  const [highlight, setHighlight] = useState<string | null>(null)
  const [hover, setHover] = useState<string | null>(null)
  // Pan and zoom sample the new view once they stop (spec 7.5): the last change wins.
  const settle = useRef<ReturnType<typeof setTimeout> | null>(null)
  const settled = useRef(onViewSettled)
  settled.current = onViewSettled
  useEffect(() => () => { if (settle.current) clearTimeout(settle.current) }, [])
  const changeView = (v: View) => {
    setView(v)
    if (!settled.current) return
    if (settle.current) clearTimeout(settle.current)
    settle.current = setTimeout(() => { settle.current = null; settled.current?.(v) }, SETTLE_MS)
  }
  // The card opens only from a click on a mark (not from the tables); it stays where the mark was clicked.
  const wrapRef = useRef<HTMLDivElement>(null)
  const cardRef = useRef<HTMLDivElement>(null)
  const pointer = useRef<{ x: number; y: number } | null>(null)
  const [cardAt, setCardAt] = useState<{ key: string; x: number; y: number } | null>(null)
  const openCard = cardAt && cardAt.key === selectedKey ? cardAt : null
  useEffect(() => {
    if (!openCard) return
    const onDown = (e: PointerEvent) => {
      const t = e.target as Node
      if (cardRef.current?.contains(t)) return
      if (t instanceof HTMLCanvasElement && wrapRef.current?.contains(t)) return // a click on the canvas re-anchors or closes it
      setCardAt(null)
    }
    document.addEventListener('pointerdown', onDown)
    return () => document.removeEventListener('pointerdown', onDown)
  }, [openCard])
  const select = (e: StreamEvent | null) => {
    const key = e ? `${e.partition}:${e.offset}` : null
    const at = pointer.current
    pointer.current = null
    setCardAt(key && at ? { key, ...at } : null)
    onSelect(key)
  }
  const shown = [...lanes.filter(l => pinned.includes(l.key)), ...lanes.filter(l => !pinned.includes(l.key))]
    .filter(l => !hidden.includes(l.key))
  const hiddenNow = hidden.filter(k => lanes.some(l => l.key === k)).length
  const colourOfValue = (v: string) => previewColour(v, colors)
  const canvasLanes: CanvasLane[] = shown.map((l, i) => ({
    key: l.key, label: l.label, colour: colors.palette[i % colors.palette.length], mode: 'events', buckets: [], events: l.events,
    message: null, messageTone: 'warn',
  }))
  const gutter: GutterLane[] = shown.map((l, i) => ({
    key: l.key, label: caption(l), colour: canvasLanes[i].colour, total: l.total, spanMs: view.t1 - view.t0,
    pinned: pinned.includes(l.key), status: null, error: false, isOther: l.isOther, otherValues: l.otherValues,
  }))
  return (
    <section className="re-panel" aria-label={ariaLabel}>
      <div className="re-lanes-wrap" ref={wrapRef} onPointerUpCapture={e => {
        const r = wrapRef.current!.getBoundingClientRect()
        pointer.current = { x: e.clientX - r.left, y: e.clientY - r.top }
      }}>
      <div className="re-lanes">
        <StreamLanes lanes={gutter} laneHeight={LANE_HEIGHT} scrollTop={scrollTop} onScroll={setScrollTop} palette={colors.palette}
          onPin={k => setPinned(p => (p.includes(k) ? p.filter(x => x !== k) : [...p, k]))}
          onHide={k => setHidden(h => (h.includes(k) ? h : [...h, k]))} onRetry={() => {}}
          lanesBy={{ kind: 'preview', label: 'lane' }} pinned={pinned} />
        <div aria-hidden="true" style={{ position: 'relative', minWidth: 0, display: 'flex' }}>
          <StreamCanvas lanes={canvasLanes} view={view} live={false} stepSeconds={1} laneHeight={LANE_HEIGHT} scrollTop={scrollTop}
            limits={LIMITS} compact selectedKey={selectedKey ? `${topic}:${selectedKey}` : null} trace={[]} isDimmed={() => false}
            colourOfValue={colourOfValue} colourBy={legendLabel} highlight={highlight} onHoverColour={setHover} markOf={markOf}
            onView={changeView} onSelect={select} />
        </div>
      </div>
      {openCard && card && (
        <div ref={cardRef} style={{ position: 'absolute', zIndex: 20, left: cardLeft(openCard.x, wrapRef.current?.clientWidth ?? CARD_W), top: openCard.y + CARD_GAP, width: CARD_W, maxWidth: '100%' }}>
          {card(openCard.key, () => setCardAt(null))}
        </div>
      )}
      </div>
      <ColourLegend dimension={{ kind: 'preview', label: legendLabel }} entries={colourLegend(canvasLanes, view, 1)}
        current={hover} onHighlight={setHighlight} />
      <MarkShapeKey marks={marks} />
      {hiddenNow > 0 && (
        <button type="button" onClick={() => setHidden([])}>Show {hiddenNow} hidden lane{hiddenNow === 1 ? '' : 's'}</button>
      )}
    </section>
  )
}
