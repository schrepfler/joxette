// Result tabs of the stream editor (Examples, Paths, Barcode, Table), the row layout control and the Replayed/Recorded toggle.
import type { ReactNode } from 'react'
import type { LayoutMode, SeqView, SplitView } from '../stream/sequenceLayout'
import type { ChipColour, SeqMarks } from './editorUrlState'
import { Segmented } from '../../design/primitives'

export type ResultTab = 'examples' | 'paths' | 'barcode' | 'table'
const TABS: { id: ResultTab; label: string }[] = [
  { id: 'examples', label: 'Examples' }, { id: 'paths', label: 'Paths' }, { id: 'barcode', label: 'Barcode' },
  { id: 'table', label: 'Table' },
]
const VIEWS: { value: SeqView; label: string }[] = [{ value: 'replayed', label: 'Replayed' }, { value: 'recorded', label: 'Recorded' }]
const LAYOUTS: { value: LayoutMode; label: string }[] = [
  { value: 'full', label: 'Full' }, { value: 'fold', label: 'Fold' }, { value: 'align', label: 'Align' }, { value: 'both', label: 'Fold + align' },
]
const MARKS: { value: SeqMarks; label: string }[] = [{ value: 'bars', label: 'Bars' }, { value: 'markers', label: 'Markers' }]
const SPLITS: { value: SplitView; label: string }[] = [{ value: 'off', label: 'Off' }, { value: 'dividers', label: 'Dividers' }, { value: 'rows', label: 'Rows' }]
const COLOURS: { value: ChipColour; label: string }[] = [{ value: 'tags', label: 'By step' }, { value: 'events', label: 'By event' }]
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
  const views = showView && <Segmented label="Sequence view" options={VIEWS} value={view} onChange={onView} />
  return (
    <div style={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0, minWidth: 0, gap: 8 }}>
      <div className="jx-tabs-bar">
        <div role="tablist" aria-label="Result views" className="jx-tabs">
          {TABS.map((t, i) => (
            <button key={t.id} type="button" role="tab" id={tabId(t.id)} aria-selected={t.id === tab}
              aria-controls={PANEL_ID} tabIndex={t.id === tab ? 0 : -1}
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
        {!showLayout && views}
      </div>
      {showLayout && (
        <div style={{ display: 'flex', alignItems: 'center', gap: '8px 12px', flexWrap: 'wrap' }}>
          <Segmented label="Row layout" options={LAYOUTS} value={layout} onChange={onLayout} />
          {views}
          {/* Recorded rows don't map onto pieces: the control is disabled there and the rows show as Off. */}
          {showSplit && (
            <Segmented label="Split" options={SPLITS.map((o) => ({ ...o, disabled: splitOff }))} value={split} onChange={onSplit}
              title={splitOff ? SPLIT_RECORDED : undefined} />
          )}
          <Segmented label="Marks" options={MARKS} value={marks} onChange={onMarks} />
          {onColour && <Segmented label="Colour" options={COLOURS} value={colour} onChange={onColour} />}
        </div>
      )}
      <div role="tabpanel" id={PANEL_ID} aria-labelledby={tabId(tab)}
        style={{ flex: 1, minHeight: 0, minWidth: 0, display: 'flex', flexDirection: 'column', border: '1px solid var(--rule)' }}>
        {children}
      </div>
    </div>
  )
}
