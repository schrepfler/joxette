// Result tabs of the stream editor (Examples, Paths, Barcode, Table), the row layout control and the Replayed/Recorded toggle.
import type { ReactNode } from 'react'
import type { LayoutMode, SeqView, SplitView } from '../stream/sequenceLayout'
import type { ChipColour, SeqMarks } from './editorUrlState'
import { btnActive } from './buttonStyles'

export type ResultTab = 'examples' | 'paths' | 'barcode' | 'table'
const TABS: { id: ResultTab; label: string }[] = [
  { id: 'examples', label: 'Examples' }, { id: 'paths', label: 'Paths' }, { id: 'barcode', label: 'Barcode' },
  { id: 'table', label: 'Table' },
]
const VIEWS: { id: SeqView; label: string }[] = [{ id: 'replayed', label: 'Replayed' }, { id: 'recorded', label: 'Recorded' }]
const LAYOUTS: { id: LayoutMode; label: string }[] = [
  { id: 'full', label: 'Full' }, { id: 'fold', label: 'Fold' }, { id: 'align', label: 'Align' }, { id: 'both', label: 'Fold + align' },
]
const MARKS: { id: SeqMarks; label: string }[] = [{ id: 'bars', label: 'Bars' }, { id: 'markers', label: 'Markers' }]
const SPLITS: { id: SplitView; label: string }[] = [{ id: 'off', label: 'Off' }, { id: 'dividers', label: 'Dividers' }, { id: 'rows', label: 'Rows' }]
const COLOURS: { id: ChipColour; label: string }[] = [{ id: 'tags', label: 'By step' }, { id: 'events', label: 'By event' }]
export const SPLIT_RECORDED = 'Split pieces show in the Replayed view'

const tabId = (t: ResultTab) => `result-tab-${t}`
const PANEL_ID = 'result-tabpanel'


export function ResultTabs(props: {
  tab: ResultTab; onTab(t: ResultTab): void; view: SeqView; onView(v: SeqView): void; children: ReactNode
  /** False hides the Replayed/Recorded toggle (it would change nothing, e.g. over an empty tree). */
  showView?: boolean
  layout: LayoutMode; onLayout(m: LayoutMode): void
  /** False hides the row layout control (the Paths tab has no rows); the marks and split controls go with it. */
  showLayout?: boolean
  marks: SeqMarks; onMarks(m: SeqMarks): void
  colour?: ChipColour; onColour?(c: ChipColour): void
  split: SplitView; onSplit(s: SplitView): void
  /** Shows the split control: some shown example has more than one piece. Disabled in the Recorded view. */
  showSplit?: boolean
  /** The tab's own controls, where the hidden ones would be. */
  tools?: ReactNode
}) {
  const {
    tab, onTab, view, onView, children, showView = true, layout, onLayout, showLayout = true, marks, onMarks, split, onSplit, colour = 'tags', onColour,
    showSplit = false, tools,
  } = props
  const splitOff = view === 'recorded'
  const go = (to: number) => {
    const next = TABS[(to + TABS.length) % TABS.length].id
    if (next !== tab) onTab(next)
    requestAnimationFrame(() => document.getElementById(tabId(next))?.focus())
  }
  const KEYS: Record<string, (i: number) => number> = {
    ArrowRight: (i) => i + 1, ArrowLeft: (i) => i - 1, Home: () => 0, End: () => TABS.length - 1,
  }
  return (
    <div style={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0, minWidth: 0, gap: 8 }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' }}>
        <div role="tablist" aria-label="Result views" style={{ display: 'flex', flexWrap: 'wrap', gap: 4 }}>
          {TABS.map((t, i) => (
            <button key={t.id} type="button" role="tab" id={tabId(t.id)} aria-selected={t.id === tab}
              aria-controls={PANEL_ID} tabIndex={t.id === tab ? 0 : -1} style={btnActive(t.id === tab)}
              // Re-clicking the active tab changes nothing (it keeps the selection and highlight).
              onClick={() => { if (t.id !== tab) onTab(t.id) }}
              onKeyDown={(e) => {
                const to = KEYS[e.key]
                if (to) { e.preventDefault(); go(to(i)) }
              }}>{t.label}</button>
          ))}
        </div>
        {tools && (
          <div style={{ display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: '4px 12px', marginLeft: 'auto', minWidth: 0 }}>{tools}</div>
        )}
        {showLayout && (
          <div role="group" aria-label="Marks" style={{ display: 'flex', gap: 4, marginLeft: 'auto' }}>
            {MARKS.map((m) => (
              <button key={m.id} type="button" aria-pressed={m.id === marks} style={btnActive(m.id === marks)}
                onClick={() => { if (m.id !== marks) onMarks(m.id) }}>{m.label}</button>
            ))}
          </div>
        )}
        {showLayout && onColour && (
          <div role="group" aria-label="Colour" style={{ display: 'flex', gap: 4 }}>
            {COLOURS.map((c) => (
              <button key={c.id} type="button" aria-pressed={c.id === colour} style={btnActive(c.id === colour)}
                onClick={() => { if (c.id !== colour) onColour(c.id) }}>{c.label}</button>
            ))}
          </div>
        )}
        {showLayout && showSplit && (
          // Recorded rows don't map onto pieces: the control is disabled there and the rows show as Off.
          <div role="group" aria-label="Split" title={splitOff ? SPLIT_RECORDED : undefined} style={{ display: 'flex', gap: 4 }}>
            {SPLITS.map((o) => (
              <button key={o.id} type="button" aria-pressed={o.id === split} style={btnActive(o.id === split)}
                disabled={splitOff} title={splitOff ? SPLIT_RECORDED : undefined}
                onClick={() => { if (o.id !== split) onSplit(o.id) }}>{o.label}</button>
            ))}
          </div>
        )}
        {showLayout && (
          <div role="group" aria-label="Row layout" style={{ display: 'flex', gap: 4 }}>
            {LAYOUTS.map((l) => (
              <button key={l.id} type="button" aria-pressed={l.id === layout} style={btnActive(l.id === layout)}
                onClick={() => { if (l.id !== layout) onLayout(l.id) }}>{l.label}</button>
            ))}
          </div>
        )}
        {showView && (
          <div role="group" aria-label="Sequence view" style={{ display: 'flex', gap: 4, marginLeft: showLayout ? undefined : 'auto' }}>
            {VIEWS.map((v) => (
              <button key={v.id} type="button" aria-pressed={v.id === view} style={btnActive(v.id === view)}
                onClick={() => onView(v.id)}>{v.label}</button>
            ))}
          </div>
        )}
      </div>
      <div role="tabpanel" id={PANEL_ID} aria-labelledby={tabId(tab)}
        style={{ flex: 1, minHeight: 0, minWidth: 0, display: 'flex', flexDirection: 'column', border: '1px solid var(--rule)' }}>
        {children}
      </div>
    </div>
  )
}
