import { useEffect, useId, useMemo, useRef, useState } from 'react'
import type { SolModelRow } from '../../api/client'
import {
  formatSolDuration, isRefusal, timingEdit, type ElementRef, type SolEdit, type TimingRule, type TimingScope,
} from './solEdits'
import { btn } from './buttonStyles'

type Kind = TimingRule['kind']
const RULES: { kind: Kind; label: string }[] = [
  { kind: 'cut', label: 'Cut' },
  { kind: 'cap', label: 'Cap at' },
  { kind: 'fixed', label: 'Fixed wait' },
  { kind: 'scale', label: 'Scale by' },
]
const UNIT_MS: Record<string, number> = { ms: 1, s: 1000, min: 60000, h: 3600000, d: 86400000 }
export const DURATION_HINT = 'Use a duration like 2s, 5min, 1h'

/** `<number>(ms|s|min|h|d)` to milliseconds, or null. */
export function parseDuration(text: string): number | null {
  const m = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|min|h|d)\s*$/.exec(text)
  return m ? Math.round(Number(m[1]) * UNIT_MS[m[2]]) : null
}

export interface TimingPanelProps {
  target: ElementRef | 'PREFIX' | 'SUFFIX'
  scope: TimingScope
  query: string
  row: SolModelRow | null
  /** The rule selected when the panel opens (default: Cap at). */
  initialKind?: Kind
  onApply(edit: SolEdit): void
  onCancel(): void
}

export function TimingPanel({ target, scope, query, row, initialKind = 'cap', onApply, onCancel }: TimingPanelProps) {
  const [kind, setKind] = useState<Kind>(initialKind)
  const [duration, setDuration] = useState('2s')
  const [factor, setFactor] = useState('2')
  const id = useId()

  const rootRef = useRef<HTMLDivElement>(null)
  // Take focus on mount (the selected rule), so the keyboard lands in the panel.
  useEffect(() => {
    rootRef.current?.querySelector<HTMLInputElement>('input[type="radio"]:checked')?.focus()
  }, [])

  const { rule, problem } = useMemo((): { rule: TimingRule | null; problem: string | null } => {
    if (kind === 'cut') return { rule: { kind: 'cut' }, problem: null }
    if (kind === 'scale') {
      const f = Number(factor)
      return Number.isFinite(f) && f > 0 && factor.trim() !== ''
        ? { rule: { kind: 'scale', factor: f }, problem: null }
        : { rule: null, problem: 'Use a number greater than 0' }
    }
    const ms = parseDuration(duration)
    return ms === null ? { rule: null, problem: DURATION_HINT } : { rule: { kind, ms }, problem: null }
  }, [kind, duration, factor])

  const edit = rule ? timingEdit(query, target, scope, rule) : null
  const refusal = edit && isRefusal(edit) ? edit.refused : null
  const error = problem ?? refusal
  const preview = edit && !isRefusal(edit)
    ? edit.changes[edit.changes.length - 1]?.insert.trim() ?? ''
    : ''
  const hints = row && (row.medianOriginalMs !== null || row.p90OriginalMs !== null)
    ? [row.medianOriginalMs !== null ? `median ${formatSolDuration(row.medianOriginalMs)}` : null,
      row.p90OriginalMs !== null ? `p90 ${formatSolDuration(row.p90OriginalMs)}` : null].filter(Boolean).join(' · ')
    : null

  return (
    <div ref={rootRef} role="dialog" aria-label="Timing" className="sol-timing-panel"
      onKeyDown={(e) => { if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); onCancel() } }}
      style={{ background: 'var(--surface-paper)', border: '1px solid var(--rule)', padding: 12, display: 'grid', gap: 8, maxWidth: 360 }}>
      <div style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{scope === 'this' ? 'This element' : 'From here on'}</div>
      <div role="radiogroup" aria-label="Rule" style={{ display: 'grid', gap: 4 }}>
        {RULES.map((r) => (
          <label key={r.kind} style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
            <input type="radio" name={`${id}-rule`} checked={kind === r.kind} onChange={() => setKind(r.kind)} />
            {r.label}
          </label>
        ))}
      </div>
      {(kind === 'cap' || kind === 'fixed') && (
        <label style={{ display: 'grid', gap: 2 }}>
          <span>Duration</span>
          <input value={duration} onChange={(e) => setDuration(e.target.value)} aria-invalid={problem !== null}
            style={{ fontFamily: 'var(--font-mono)' }} />
        </label>
      )}
      {kind === 'scale' && (
        <label style={{ display: 'grid', gap: 2 }}>
          <span>Factor</span>
          <input value={factor} onChange={(e) => setFactor(e.target.value)} aria-invalid={problem !== null}
            style={{ fontFamily: 'var(--font-mono)' }} />
        </label>
      )}
      {hints && <div style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{hints}</div>}
      {preview && <code style={{ fontFamily: 'var(--font-mono)', color: 'var(--ink-primary)' }}>{preview}</code>}
      {error && <div role="alert" style={{ color: 'var(--signal-error-ink)', fontSize: 12 }}>{error}</div>}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" style={btn} onClick={onCancel}>Cancel</button>
        <button type="button" style={btn} disabled={error !== null || !edit || isRefusal(edit)}
          onClick={() => { if (edit && !isRefusal(edit)) onApply(edit) }}>Apply</button>
      </div>
    </div>
  )
}
