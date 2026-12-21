// Result tabs of the stream editor (Examples, Sunburst, Barcode) and the Replayed/Recorded toggle.
import type { ReactNode } from 'react'
import type { SeqView } from '../stream/sequenceLayout'

export type ResultTab = 'examples' | 'sunburst' | 'barcode'
const TABS: { id: ResultTab; label: string }[] = [
  { id: 'examples', label: 'Examples' }, { id: 'sunburst', label: 'Sunburst' }, { id: 'barcode', label: 'Barcode' },
]
const VIEWS: { id: SeqView; label: string }[] = [{ id: 'replayed', label: 'Replayed' }, { id: 'recorded', label: 'Recorded' }]

const tabId = (t: ResultTab) => `result-tab-${t}`
const PANEL_ID = 'result-tabpanel'

const btn = (active: boolean) => ({
  font: 'inherit', fontSize: 13, padding: '3px 10px', border: '1px solid var(--rule)', cursor: 'pointer',
  background: active ? 'var(--surface-sunken, var(--surface-paper))' : 'var(--surface-paper)',
  color: 'var(--ink-primary)', fontWeight: active ? 600 : 400,
}) as const

export function ResultTabs(props: {
  tab: ResultTab; onTab(t: ResultTab): void; view: SeqView; onView(v: SeqView): void; children: ReactNode
  /** False hides the Replayed/Recorded toggle (it would change nothing, e.g. over an empty tree). */
  showView?: boolean
}) {
  const { tab, onTab, view, onView, children, showView = true } = props
  const go = (to: number) => {
    const next = TABS[(to + TABS.length) % TABS.length].id
    if (next !== tab) onTab(next)
    requestAnimationFrame(() => document.getElementById(tabId(next))?.focus())
  }
  const KEYS: Record<string, (i: number) => number> = {
    ArrowRight: (i) => i + 1, ArrowLeft: (i) => i - 1, Home: () => 0, End: () => TABS.length - 1,
  }
  return (
    <div style={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0, gap: 8 }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' }}>
        <div role="tablist" aria-label="Result views" style={{ display: 'flex', gap: 4 }}>
          {TABS.map((t, i) => (
            <button key={t.id} type="button" role="tab" id={tabId(t.id)} aria-selected={t.id === tab}
              aria-controls={PANEL_ID} tabIndex={t.id === tab ? 0 : -1} style={btn(t.id === tab)}
              // Re-clicking the active tab changes nothing (it keeps the selection and highlight).
              onClick={() => { if (t.id !== tab) onTab(t.id) }}
              onKeyDown={(e) => {
                const to = KEYS[e.key]
                if (to) { e.preventDefault(); go(to(i)) }
              }}>{t.label}</button>
          ))}
        </div>
        {showView && (
          <div role="group" aria-label="Sequence view" style={{ display: 'flex', gap: 4, marginLeft: 'auto' }}>
            {VIEWS.map((v) => (
              <button key={v.id} type="button" aria-pressed={v.id === view} style={btn(v.id === view)}
                onClick={() => onView(v.id)}>{v.label}</button>
            ))}
          </div>
        )}
      </div>
      <div role="tabpanel" id={PANEL_ID} aria-labelledby={tabId(tab)}
        style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column', border: '1px solid var(--rule)' }}>
        {children}
      </div>
    </div>
  )
}
