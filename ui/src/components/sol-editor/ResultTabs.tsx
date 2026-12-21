// Result tabs of the stream editor (Examples, Sunburst, Barcode), the row layout control and the Replayed/Recorded toggle.
import type { ReactNode } from 'react'
import type { LayoutMode, SeqView } from '../stream/sequenceLayout'
import { btnActive } from './buttonStyles'

export type ResultTab = 'examples' | 'sunburst' | 'barcode'
const TABS: { id: ResultTab; label: string }[] = [
  { id: 'examples', label: 'Examples' }, { id: 'sunburst', label: 'Sunburst' }, { id: 'barcode', label: 'Barcode' },
]
const VIEWS: { id: SeqView; label: string }[] = [{ id: 'replayed', label: 'Replayed' }, { id: 'recorded', label: 'Recorded' }]
const LAYOUTS: { id: LayoutMode; label: string }[] = [
  { id: 'full', label: 'Full' }, { id: 'fold', label: 'Fold' }, { id: 'align', label: 'Align' }, { id: 'both', label: 'Fold + align' },
]

const tabId = (t: ResultTab) => `result-tab-${t}`
const PANEL_ID = 'result-tabpanel'


export function ResultTabs(props: {
  tab: ResultTab; onTab(t: ResultTab): void; view: SeqView; onView(v: SeqView): void; children: ReactNode
  /** False hides the Replayed/Recorded toggle (it would change nothing, e.g. over an empty tree). */
  showView?: boolean
  layout: LayoutMode; onLayout(m: LayoutMode): void
  /** False hides the row layout control (the Sunburst tab has no rows). */
  showLayout?: boolean
}) {
  const { tab, onTab, view, onView, children, showView = true, layout, onLayout, showLayout = true } = props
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
        <div role="tablist" aria-label="Result views" style={{ display: 'flex', gap: 4 }}>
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
        {showLayout && (
          <div role="group" aria-label="Row layout" style={{ display: 'flex', gap: 4, marginLeft: 'auto' }}>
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
