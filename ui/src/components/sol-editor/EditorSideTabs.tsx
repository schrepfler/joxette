// The tabs under the query: its steps, the events and fields it can use, and the queries tried before.
import { useEffect, useId, useState, type ReactNode } from 'react'
import type { SolHints } from '../../api/client'
import { eventsOfTag } from '../sol-hints'
import { Button } from '../../design/primitives'
import { patternEvent, patternLabels, patternTags } from './solEdits'

const TABS = [{ id: 'model', label: 'Model' }, { id: 'events', label: 'Events' }, { id: 'fields', label: 'Fields' }, { id: 'history', label: 'History' }] as const
type Tab = typeof TABS[number]['id']

export interface EditorSideTabsProps {
  /** The sequence model. */
  children: ReactNode
  /** Names the form open in the model: a new one brings the Model tab up, and the form outlives a look at another tab. */
  modelForm?: string | null
  query: string
  hints?: SolHints
  /** Event names, for when no message was sampled. */
  events: string[]
  history: string[]
  onClearHistory(): void
  /** Puts what `make` gives for the text before the cursor there. */
  onInsert(make: (before: string) => string): void
  /** Replaces the whole query. */
  onRestore(query: string): void
}

const quiet = { fontSize: 12, color: 'var(--ink-secondary)' } as const
const list = { listStyle: 'none', margin: 0, padding: 0, display: 'grid', gap: 2 } as const
const pick = {
  display: 'flex', gap: 8, alignItems: 'baseline', width: '100%', padding: '3px 6px', border: 0, background: 'none', color: 'inherit',
  font: 'inherit', fontSize: 13, textAlign: 'left', cursor: 'pointer', minWidth: 0,
} as const
const name = { fontFamily: 'var(--font-mono)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' } as const

/** The field as it goes after `before`: alone after a dot, else with a step of the query that takes `event`. */
export function fieldInsert(query: string, event: string, field: string, before: string): string {
  if (/[\w\])]\.$/.test(before)) return field
  // an event by itself in the pattern is a step of its name
  const tag = [...patternTags(query), ...patternLabels(query)].find((t) => (t === event && /^[A-Za-z_]\w*$/.test(t)) || eventsOfTag(query, t)?.includes(event))
  return tag === undefined ? field : `${tag}[0].${field}`
}

export function EditorSideTabs({ children, modelForm = null, query, hints, events, history, onClearHistory, onInsert, onRestore }: EditorSideTabsProps) {
  const id = useId()
  const [tab, setTab] = useState<Tab>('model')
  useEffect(() => { if (modelForm !== null) setTab('model') }, [modelForm])
  const [chosen, setChosen] = useState<string | null>(null)
  const sampled = hints?.events ?? []
  const listed = sampled.length > 0 ? sampled.map((e) => e.name) : events
  const event = sampled.find((e) => e.name === chosen) ?? sampled[0]
  const go = (i: number) => {
    const next = TABS[(i + TABS.length) % TABS.length].id
    setTab(next)
    document.getElementById(`${id}-${next}`)?.focus()
  }
  return (
    <div style={{ display: 'grid', gap: 8 }}>
      <div role="tablist" aria-label="Query help" className="jx-tabs">
        {TABS.map((t, i) => (
          <button key={t.id} id={`${id}-${t.id}`} type="button" role="tab" aria-selected={t.id === tab} aria-controls={`${id}-panel`}
            tabIndex={t.id === tab ? 0 : -1} onClick={() => setTab(t.id)}
            onKeyDown={(e) => {
              const to = e.key === 'ArrowRight' ? i + 1 : e.key === 'ArrowLeft' ? i - 1 : e.key === 'Home' ? 0 : e.key === 'End' ? TABS.length - 1 : null
              if (to === null) return
              e.preventDefault()
              go(to)
            }}>{t.label}</button>
        ))}
      </div>
      <div role="tabpanel" id={`${id}-panel`} aria-labelledby={`${id}-${tab}`} style={{ display: 'grid', gap: 6, minWidth: 0 }}>
        {(tab === 'model' || modelForm !== null) && <div hidden={tab !== 'model'}>{children}</div>}
        {tab === 'events' && (listed.length === 0 ? <p style={quiet}>No events known yet</p> : (
          <ul aria-label="Events" style={list}>
            {listed.map((e) => (
              <li key={e}>
                <button type="button" className="sm-step" style={pick} title={`Insert ${e} at the cursor`}
                  onClick={() => onInsert(() => patternEvent(e))}><span style={name}>{e}</span></button>
              </li>
            ))}
            {hints?.eventsCut && <li style={quiet}>Only the events with the newest messages are listed</li>}
          </ul>
        ))}
        {tab === 'fields' && (!event ? <p style={quiet}>No fields known yet</p> : (
          <>
            <label style={{ ...quiet, display: 'flex', gap: 6, alignItems: 'center' }}>
              <span style={{ whiteSpace: 'nowrap' }}>Fields of</span>{' '}
              <select className="jx-input-box" value={event.name} onChange={(e) => setChosen(e.target.value)} style={{ minWidth: 0, width: 'auto', flex: '0 1 auto' }}>
                {sampled.map((e) => <option key={e.name} value={e.name}>{e.name}</option>)}
              </select>
            </label>
            <ul aria-label="Fields" style={list}>
              {event.fields.map((f) => {
                const values = f.values.slice(0, 3).map((v) => String(v.value)).join(', ')
                  || (f.min !== undefined && f.max !== undefined ? `${f.min} to ${f.max}` : f.example ?? '')
                return (
                  <li key={f.name}>
                    <button type="button" className="sm-step" style={pick} title={`Insert ${f.name} at the cursor`}
                      onClick={() => onInsert((before) => fieldInsert(query, event.name, f.name, before))}>
                      <span style={{ ...name, flex: 'none', maxWidth: '55%' }}>{f.name}</span>
                      <span style={{ ...quiet, flex: 'none' }}>{f.kind}</span>
                      <span style={{ ...quiet, ...name, fontSize: 12 }}>{values}</span>
                    </button>
                  </li>
                )
              })}
            </ul>
            {event.fields.length === 0 && <p style={quiet}>No fields in its newest messages</p>}
          </>
        ))}
        {tab === 'history' && (history.length === 0 ? <p style={quiet}>Queries you try are listed here, in this browser only</p> : (
          <>
            <ul aria-label="Earlier queries" style={list}>
              {history.map((q) => (
                <li key={q} style={{ borderBottom: '1px solid var(--rule)' }}>
                  <button type="button" className="sm-step" style={pick} disabled={q === query.trim()} title={q} onClick={() => onRestore(q)}>
                    <span style={{ ...name, whiteSpace: 'pre', fontSize: 12, opacity: q === query.trim() ? 0.55 : 1 }}>
                      {q.split('\n').slice(0, 3).join('\n') + (q.split('\n').length > 3 ? '\n…' : '')}
                    </span>
                  </button>
                </li>
              ))}
            </ul>
            <Button type="button" style={{ justifySelf: 'start' }} size="sm" variant="ghost" onClick={onClearHistory}>Clear history</Button>
          </>
        ))}
      </div>
    </div>
  )
}
