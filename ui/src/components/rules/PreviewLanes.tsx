import { useMemo, useState } from 'react'
import type { StreamEvent } from '../../api/streamTimeline'
import { fmtCount, MISS, type MessageView, type PreviewLane } from '../../lib/previewModel'
import { ABS_MAX_SPAN_MS, ABS_MIN_SPAN_MS } from '../../stores/timeWindow'
import { StreamCanvas, type CanvasLane } from '../stream/StreamCanvas'
import { StreamLanes, type GutterLane } from '../stream/StreamLanes'
import { ColourLegend } from '../stream/StreamLegend'
import { colourIndex, readStreamColors } from '../stream/streamDraw'
import type { View } from '../stream/streamLayout'
import { colourLegend } from '../stream/streamView'
import '../stream/stream.css'
import './rules.css'

const LANE_HEIGHT = 36
const LIMITS = { minMs: ABS_MIN_SPAN_MS, maxMs: ABS_MAX_SPAN_MS }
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
export function PreviewLanes({ topic, lanes, caption, selectedKey, onSelect, markOf, legendLabel, ariaLabel }: {
  topic: string
  lanes: PreviewLane[]
  caption(l: PreviewLane): string
  /** `<partition>:<offset>` of the selected message. */
  selectedKey: string | null
  onSelect(key: string | null): void
  markOf: (e: StreamEvent) => 'hollow' | 'outline' | null
  legendLabel: string
  ariaLabel: string
}) {
  const colors = useMemo(() => readStreamColors(), [])
  const span = sampleView(lanes)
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
  const shown = [...lanes.filter(l => pinned.includes(l.key)), ...lanes.filter(l => !pinned.includes(l.key))]
    .filter(l => !hidden.includes(l.key))
  const hiddenNow = hidden.filter(k => lanes.some(l => l.key === k)).length
  const colourOfValue = (v: string) => (v === MISS ? colors.warn : colors.palette[colourIndex(v, colors.palette.length)])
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
      <div className="re-lanes">
        <StreamLanes lanes={gutter} laneHeight={LANE_HEIGHT} scrollTop={scrollTop} onScroll={setScrollTop} palette={colors.palette}
          onPin={k => setPinned(p => (p.includes(k) ? p.filter(x => x !== k) : [...p, k]))}
          onHide={k => setHidden(h => (h.includes(k) ? h : [...h, k]))} onRetry={() => {}}
          lanesBy={{ kind: 'preview', label: 'lane' }} pinned={pinned} />
        <div aria-hidden="true" style={{ position: 'relative', minWidth: 0, display: 'flex' }}>
          <StreamCanvas lanes={canvasLanes} view={view} live={false} stepSeconds={1} laneHeight={LANE_HEIGHT} scrollTop={scrollTop}
            limits={LIMITS} compact selectedKey={selectedKey ? `${topic}:${selectedKey}` : null} trace={[]} isDimmed={() => false}
            colourOfValue={colourOfValue} colourBy={legendLabel} highlight={highlight} onHoverColour={setHover} markOf={markOf}
            onView={v => setView(v)} onSelect={e => onSelect(e ? `${e.partition}:${e.offset}` : null)} />
        </div>
      </div>
      <ColourLegend dimension={{ kind: 'preview', label: legendLabel }} entries={colourLegend(canvasLanes, view, 1)}
        current={hover} onHighlight={setHighlight} />
      {hiddenNow > 0 && (
        <button type="button" onClick={() => setHidden([])}>Show {hiddenNow} hidden lane{hiddenNow === 1 ? '' : 's'}</button>
      )}
    </section>
  )
}
