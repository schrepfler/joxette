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
}) {
  const { tab, onTab, view, onView, children } = props
  const move = (from: number, delta: number) => {
    const next = TABS[(from + delta + TABS.length) % TABS.length].id
    onTab(next)
    requestAnimationFrame(() => document.getElementById(tabId(next))?.focus())
  }
  return (
    <div style={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0, gap: 8 }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' }}>
        <div role="tablist" aria-label="Result views" style={{ display: 'flex', gap: 4 }}>
          {TABS.map((t, i) => (
            <button key={t.id} type="button" role="tab" id={tabId(t.id)} aria-selected={t.id === tab}
              aria-controls={PANEL_ID} tabIndex={t.id === tab ? 0 : -1} style={btn(t.id === tab)}
              onClick={() => onTab(t.id)}
              onKeyDown={(e) => {
                if (e.key === 'ArrowRight') { e.preventDefault(); move(i, 1) }
                else if (e.key === 'ArrowLeft') { e.preventDefault(); move(i, -1) }
              }}>{t.label}</button>
          ))}
        </div>
        <div role="group" aria-label="Sequence view" style={{ display: 'flex', gap: 4, marginLeft: 'auto' }}>
          {VIEWS.map((v) => (
            <button key={v.id} type="button" aria-pressed={v.id === view} style={btn(v.id === view)}
              onClick={() => onView(v.id)}>{v.label}</button>
          ))}
        </div>
      </div>
      <div role="tabpanel" id={PANEL_ID} aria-labelledby={tabId(tab)}
        style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column', border: '1px solid var(--rule)' }}>
        {children}
      </div>
    </div>
  )
}
