import { useEffect, useRef, useState } from 'react'
import { NONE_LANE, type FilterChip, type LaneDimension } from '../../api/streamTimeline'
import { short, swatchCss } from './streamDraw'
import type { LegendEntry } from './streamView'

/** Entries shown before "+N more". */
export const LEGEND_MAX = 12
/** `(none)` has no palette colour: the canvas draws events and density slices without a value in their lane's colour. */
const NONE_TITLE = 'No value: drawn in the lane colour'

export interface ColourLegendProps {
  dimension: LaneDimension
  /** The colour groups in view, most events first (`colourLegend`). */
  entries: LegendEntry[]
  /** The panel's chips: an entry with a dim chip `dim:<dimension>:<value>` is pinned. */
  filters: FilterChip[]
  /** The colour value of the event under the canvas pointer (null: none). */
  current: string | null
  /** Hover or focus on an entry highlights its group (no URL change); null clears it. */
  onHighlight(value: string | null): void
  /** A click toggles the entry's dim chip. */
  onToggleDim(value: string): void
}

/**
 * I2 and spec §2: what each colour means, as buttons. Hover or focus highlights a group on every lane, a click pins
 * it as a dim chip, the canvas pointer marks its event's entry. Counts are not in the buttons' names, so live
 * updates are not announced. Hover and focus are tracked apart (the highlight is `hover ?? focus`), and an entry that
 * leaves the list (filtered out, collapsed, out of view) drops its hover or focus, as it gets no leave or blur.
 */
export function ColourLegend({ dimension, entries, filters, current, onHighlight, onToggleDim }: ColourLegendProps) {
  const [expanded, setExpanded] = useState(false)
  const [needle, setNeedle] = useState('')
  const lower = needle.trim().toLowerCase()
  const shown = expanded ? entries.filter(e => e.value.toLowerCase().includes(lower)) : entries.slice(0, LEGEND_MAX)
  const rest = Math.max(0, entries.length - LEGEND_MAX)
  const pinned = (value: string) => filters.some(c => c.mode === 'dim' && c.key === dimension && c.value === value)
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
  const shownKey = shown.map(e => e.value).join('\u0000')
  useEffect(() => {
    const visible = new Set(shownKey === '' ? [] : shownKey.split('\u0000'))
    if (hover.current !== null && !visible.has(hover.current)) hover.current = null
    if (focus.current !== null && !visible.has(focus.current)) focus.current = null
    report()
  }, [shownKey])
  // An unmounted legend (a new colour dimension, no colour) leaves no highlight behind.
  useEffect(() => () => {
    if (reported.current !== null) onHighlightRef.current(null)
  }, [])
  return (
    <div className="sv-legend" role="group" aria-label={`Colour legend: ${dimension}`} data-testid="stream-legend"
      data-expanded={expanded ? 'true' : undefined}>
      <span className="sv-legend-title">Colour · {dimension}</span>
      {entries.length === 0 && <span className="sv-legend-empty">no values in view</span>}
      {expanded && (
        <input className="sv-legend-filter" aria-label="Filter colour values" placeholder="Filter values" value={needle}
          autoComplete="off" spellCheck={false} onChange={e => setNeedle(e.target.value)} />
      )}
      <ul className="sv-legend-list">
        {shown.map(e => {
          const isPinned = pinned(e.value)
          const none = e.value === NONE_LANE
          return (
            <li key={e.value}>
              <button type="button" className="sv-legend-entry" data-testid="stream-legend-entry"
                aria-pressed={isPinned} aria-current={current === e.value ? 'true' : undefined}
                title={`${none ? `${NONE_TITLE}. ` : ''}Click to ${isPinned ? 'unpin' : 'pin'} a highlight.`}
                onPointerEnter={() => { hover.current = e.value; report() }}
                onPointerLeave={() => { if (hover.current === e.value) hover.current = null; report() }}
                onFocus={() => { focus.current = e.value; report() }}
                onBlur={() => { if (focus.current === e.value) focus.current = null; report() }}
                onClick={() => onToggleDim(e.value)}>
                <span className="sv-swatch" aria-hidden="true" data-none={none ? 'true' : undefined} style={swatchCss(e.value)} />
                <span className="v">{e.value}</span>
                <span className="n" aria-hidden="true">{short(e.count)}</span>
              </button>
            </li>
          )
        })}
        {expanded && lower !== '' && shown.length === 0 && <li className="sv-legend-empty">No values match</li>}
      </ul>
      {(rest > 0 || expanded) && (
        <button type="button" className="sv-legend-more" aria-expanded={expanded} data-testid="stream-legend-more"
          onClick={() => { setExpanded(!expanded); setNeedle('') }}>
          {expanded ? 'Show fewer' : `+${rest} more`}
        </button>
      )}
    </div>
  )
}
