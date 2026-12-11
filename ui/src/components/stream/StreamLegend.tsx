import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { draggable } from '@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter'
import { pointerOutsideOfPreview } from '@atlaskit/pragmatic-drag-and-drop/element/pointer-outside-of-preview'
import { setCustomNativeDragPreview } from '@atlaskit/pragmatic-drag-and-drop/element/set-custom-native-drag-preview'
import { NONE_LANE, type FilterChip, type LaneDimension, type StreamSource } from '../../api/streamTimeline'
import { short, swatchCss } from './streamDraw'
import { legendDragData, renderLegendPreview } from './streamSplit'
import type { LegendEntry } from './streamView'
import { useDisplayValue } from './matcherLabels'

/** Entries shown before "+N more". */
export const LEGEND_MAX = 12
/** `(none)` has no palette colour: the canvas draws events and density slices without a value in their lane's colour. */
const NONE_TITLE = 'No value: drawn in the lane colour'

/** A colour dimension that is not a timeline dimension (the editor preview's "deciding matcher"). */
export interface PreviewDimension { kind: 'preview'; label: string }

export const dimensionLabel = (d: LaneDimension | PreviewDimension): string => (typeof d === 'string' ? d : d.label)

/** The panel a legend entry is dragged out of (/timeline). */
export interface LegendDragContext { panel: number; source: StreamSource; lanesBy: LaneDimension }

export interface ColourLegendProps {
  dimension: LaneDimension | PreviewDimension
  /** The colour groups in view, most events first (`colourLegend`). */
  entries: LegendEntry[]
  /** The panel's chips: an entry with a dim chip `dim:<dimension>:<value>` is pinned. Absent: entries are not pinnable. */
  filters?: FilterChip[]
  /** The colour value of the event under the canvas pointer (null: none). */
  current: string | null
  /** Hover or focus on an entry highlights its group (no URL change); null clears it. */
  onHighlight(value: string | null): void
  /** A click toggles the entry's dim chip. Absent: entries do not toggle. */
  onToggleDim?(value: string): void
  /** /timeline: entries drag out into a new timeline (`stream-legend-group`, no modifier key). */
  drag?: LegendDragContext | null
  /** "Open in a new timeline", the entry's context action (context-menu key, Shift+F10, right-click). */
  onOpenInNewTimeline?: (value: string) => void
  /** Set when the action cannot run now (/timeline at its panel limit): the item is disabled and this explains why. */
  openDisabledReason?: string | null
}

interface EntryProps {
  entry: LegendEntry
  dimension: LaneDimension | PreviewDimension
  pinned: boolean
  current: boolean
  drag: LegendDragContext | null
  hint: string
  onEnter(value: string): void
  onLeave(value: string): void
  onFocus(value: string): void
  onBlur(value: string): void
  /** A drag start drops the entry's hover and focus: the pointer is carried away without a leave. */
  onDragStart(value: string): void
  onToggleDim: ((value: string) => void) | null
  onContextAction: ((value: string, trigger: HTMLElement) => void) | null
}

function LegendEntryButton({
  entry, dimension, pinned, current, drag, hint, onEnter, onLeave, onFocus, onBlur, onDragStart, onToggleDim, onContextAction,
}: EntryProps) {
  const ref = useRef<HTMLSpanElement>(null)
  // Read at drag start: a re-render (live counts, a new callback) must not re-register the draggable.
  const dragRef = useRef(drag)
  dragRef.current = drag
  const dragStartRef = useRef(onDragStart)
  dragStartRef.current = onDragStart
  const draggableOn = drag !== null
  const display = useDisplayValue()
  const dimensionKey = dimensionLabel(dimension)
  useEffect(() => {
    const el = ref.current
    if (!el || !draggableOn || typeof dimension !== 'string') return
    return draggable({
      element: el,
      getInitialData: () => (dragRef.current ? legendDragData(dragRef.current, dimension, entry.value) : {}),
      onGenerateDragPreview: ({ nativeSetDragImage }) => setCustomNativeDragPreview({
        nativeSetDragImage,
        getOffset: pointerOutsideOfPreview({ x: '16px', y: '8px' }),
        render: ({ container }) => renderLegendPreview(container, entry.value),
      }),
      onDragStart: () => dragStartRef.current(entry.value),
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps -- dimensionKey stands for dimension
  }, [draggableOn, dimensionKey, entry.value])
  const none = entry.value === NONE_LANE
  // Not a <button>: Firefox does not start a native drag from a button (or inside one). A role=button span drags everywhere.
  const activate = () => onToggleDim?.(entry.value)
  return (
    <span ref={ref} role="button" tabIndex={0} className="sv-legend-entry" data-testid="stream-legend-entry"
      aria-pressed={onToggleDim ? pinned : undefined} aria-current={current ? 'true' : undefined}
      title={`${none ? `${NONE_TITLE}. ` : ''}${onToggleDim ? `Click to ${pinned ? 'unpin' : 'pin'} a highlight.` : ''}${hint}`.trim() || undefined}
      onPointerEnter={() => onEnter(entry.value)} onPointerLeave={() => onLeave(entry.value)}
      onFocus={() => onFocus(entry.value)} onBlur={() => onBlur(entry.value)}
      onClick={activate}
      onKeyDown={e => {
        if (e.target !== e.currentTarget) return
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault()
          activate()
        } else if (onContextAction && (e.key === 'ContextMenu' || (e.key === 'F10' && e.shiftKey))) {
          e.preventDefault()
          onContextAction(entry.value, e.currentTarget)
        }
      }}
      onContextMenu={e => {
        if (!onContextAction) return
        e.preventDefault()
        onContextAction(entry.value, e.currentTarget)
      }}>
      <span className="sv-swatch" aria-hidden="true" data-none={none ? 'true' : undefined} style={swatchCss(entry.value)} />
      <span className="v">{typeof dimension === 'string' ? display(dimension, entry.value) : entry.value}</span>
      <span className="n" aria-hidden="true">{short(entry.count)}</span>
    </span>
  )
}

/**
 * I2 and spec §2-3: what each colour means, as buttons. Hover or focus highlights a group on every lane, a click pins
 * it as a dim chip, the canvas pointer marks its event's entry. On /timeline an entry drags out into a new timeline;
 * on both, its context menu (right-click, the context-menu key, Shift+F10) opens one, next to the entry. Counts are not in the
 * buttons' names, so live updates are not announced. Hover and focus are tracked apart (the highlight is `hover ?? focus`), and an entry that
 * leaves the list (filtered out, collapsed, out of view) drops its hover or focus, as it gets no leave or blur.
 */
export function ColourLegend({
  dimension, entries, filters, current, onHighlight, onToggleDim, drag: dragProp = null, onOpenInNewTimeline, openDisabledReason = null,
}: ColourLegendProps) {
  const drag = typeof dimension === 'string' ? dragProp : null
  const [expanded, setExpanded] = useState(false)
  const [needle, setNeedle] = useState('')
  const [menu, setMenu] = useState<string | null>(null)
  const menuRef = useRef<HTMLDivElement>(null)
  const legendRef = useRef<HTMLDivElement>(null)
  /** Where the menu sits, in the legend's coordinates: below its entry, kept inside the legend and the viewport. */
  const [menuPos, setMenuPos] = useState<{ left: number; top: number } | null>(null)
  /** The entry the menu was opened on: Escape gives it focus back. */
  const menuTrigger = useRef<HTMLElement | null>(null)
  useEffect(() => {
    if (menu === null) return
    const onPointer = (e: PointerEvent) => {
      if (menuRef.current && e.target instanceof Node && !menuRef.current.contains(e.target)) setMenu(null)
    }
    document.addEventListener('pointerdown', onPointer)
    return () => document.removeEventListener('pointerdown', onPointer)
  }, [menu])
  const lower = needle.trim().toLowerCase()
  const display = useDisplayValue()
  const shown = expanded
    ? entries.filter(e => e.value.toLowerCase().includes(lower)
      || (typeof dimension === 'string' && display(dimension, e.value).toLowerCase().includes(lower)))
    : entries.slice(0, LEGEND_MAX)
  const rest = Math.max(0, entries.length - LEGEND_MAX)
  const pinned = (value: string) => (filters ?? []).some(c => c.mode === 'dim' && c.key === dimension && c.value === value)
  const hover = useRef<string | null>(null)
  const focus = useRef<string | null>(null)
  const reported = useRef<string | null>(null)
  const onHighlightRef = useRef(onHighlight)
  onHighlightRef.current = onHighlight
  const report = () => {
    const next = hover.current ?? focus.current
    if (next === reported.current) return
    reported.current = next
    onHighlightRef.current(next)
  }
  const contextAction = onOpenInNewTimeline
    ? (value: string, trigger: HTMLElement) => {
      menuTrigger.current = trigger
      const box = legendRef.current?.getBoundingClientRect()
      const t = trigger.getBoundingClientRect()
      setMenuPos({ left: t.left - (box?.left ?? 0), top: t.bottom - (box?.top ?? 0) + 2 })
      setMenu(value)
    } : null
  const hint = drag ? ' Drag out, or right-click, to open it in a new timeline.'
    : contextAction ? ' Right-click to open it in a new timeline.' : ''
  // Measured once rendered: keep the menu inside the legend's width, and above its entry when there is no room below.
  useLayoutEffect(() => {
    const m = menuRef.current
    const box = legendRef.current?.getBoundingClientRect()
    const t = menuTrigger.current?.getBoundingClientRect()
    if (menu === null || !m || !box || !t) return
    const w = m.offsetWidth
    const h = m.offsetHeight
    setMenuPos(p => {
      if (!p) return p
      let { left, top } = p
      if (w > 0) left = Math.max(0, Math.min(left, box.width - w))
      if (h > 0 && t.bottom + 2 + h > window.innerHeight && t.top - 2 - h >= 0) top = t.top - box.top - 2 - h
      return left === p.left && top === p.top ? p : { left, top }
    })
  }, [menu])
  const shownKey = shown.map(e => e.value).join('\u0000')
  useEffect(() => {
    const visible = new Set(shownKey === '' ? [] : shownKey.split('\u0000'))
    if (hover.current !== null && !visible.has(hover.current)) hover.current = null
    if (focus.current !== null && !visible.has(focus.current)) focus.current = null
    report()
    // The menu's entry left the list (filtered out, collapsed, out of view): its menu goes with it.
    setMenu(m => (m !== null && !visible.has(m) ? null : m))
  }, [shownKey])
  // An unmounted legend (a new colour dimension, no colour) leaves no highlight behind.
  useEffect(() => () => {
    if (reported.current !== null) onHighlightRef.current(null)
  }, [])
  return (
    <div ref={legendRef} className="sv-legend" role="group" aria-label={`Colour legend: ${dimensionLabel(dimension)}`} data-testid="stream-legend"
      data-expanded={expanded ? 'true' : undefined}>
      <span className="sv-legend-title">Colour · {dimensionLabel(dimension)}</span>
      {entries.length === 0 && <span className="sv-legend-empty">no values in view</span>}
      {expanded && (
        <input className="sv-legend-filter" aria-label="Filter colour values" placeholder="Filter values" value={needle}
          autoComplete="off" spellCheck={false} onChange={e => setNeedle(e.target.value)} />
      )}
      <ul className="sv-legend-list">
        {shown.map(e => (
          <li key={e.value}>
            <LegendEntryButton entry={e} dimension={dimension} pinned={pinned(e.value)} current={current === e.value}
              drag={drag} hint={hint} onToggleDim={onToggleDim ?? null} onContextAction={contextAction}
              onEnter={v => { hover.current = v; report() }}
              onLeave={v => { if (hover.current === v) hover.current = null; report() }}
              onFocus={v => { focus.current = v; report() }}
              onBlur={v => { if (focus.current === v) focus.current = null; report() }}
              onDragStart={v => {
                if (hover.current === v) hover.current = null
                if (focus.current === v) focus.current = null
                report()
              }} />
          </li>
        ))}
        {expanded && lower !== '' && shown.length === 0 && <li className="sv-legend-empty">No values match</li>}
      </ul>
      {(rest > 0 || expanded) && (
        <button type="button" className="sv-legend-more" aria-expanded={expanded} data-testid="stream-legend-more"
          onClick={() => { setExpanded(!expanded); setNeedle('') }}>
          {expanded ? 'Show fewer' : `+${rest} more`}
        </button>
      )}
      {menu !== null && onOpenInNewTimeline && (
        <div ref={menuRef} className="sv-legend-menu" role="menu" aria-label={`Actions for ${menu}`} data-testid="stream-legend-menu"
          style={menuPos ?? undefined}
          // A mouse press must not move focus (Safari does not focus buttons): the blur below would close the menu.
          onMouseDown={e => e.preventDefault()}
          onBlur={e => {
            if (!(e.relatedTarget instanceof Node && e.currentTarget.contains(e.relatedTarget))) setMenu(null)
          }}
          onKeyDown={e => {
            if (e.key !== 'Escape') return
            e.preventDefault()
            setMenu(null)
            menuTrigger.current?.focus()
          }}>
          <button type="button" role="menuitem" autoFocus aria-disabled={openDisabledReason ? true : undefined}
            title={openDisabledReason ?? undefined} onClick={() => {
              if (openDisabledReason) return
              const value = menu
              setMenu(null)
              onOpenInNewTimeline(value)
            }}>Open in a new timeline</button>
        </div>
      )}
    </div>
  )
}
