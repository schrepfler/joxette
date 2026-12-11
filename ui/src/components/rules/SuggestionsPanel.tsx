import { useState } from 'react'
import type { PreviewSuggestion } from '../../api/ruleEditor'
import { fmtCount } from '../../lib/previewModel'
import './rules.css'
import { Button } from '../../design/primitives'

/** Dismissed suggestions, per browser, topic and type (spec 6.2). */
export const dismissedKey = (topic: string, scope: string): string => `joxette:rule-suggestions-dismissed:${topic}:${scope}`
/** A suggestion's identity: the rule it would add (a discriminator's label source too, so firstKey isn't another rule's id). */
const idOf = (s: PreviewSuggestion) => `${s.source}\u0000${s.expression ?? ''}${s.labelFrom ? `\u0000${s.labelFrom}` : ''}`

/** What the suggestion reads: its expression, the key, or a top-level object's first key. */
const nameOf = (s: PreviewSuggestion) => (s.labelFrom === 'firstKey' ? 'first object key' : s.expression ?? 'the key')

function readDismissed(key: string): string[] {
  try {
    const raw = localStorage.getItem(key)
    const parsed: unknown = raw ? JSON.parse(raw) : []
    return Array.isArray(parsed) ? parsed.filter((x): x is string => typeof x === 'string') : []
  } catch {
    return []
  }
}

/**
 * Spec 6.2: "value · in 23 of 23 coverage messages · 9 distinct ids · agrees with matcher 1"; a tagging discriminator
 * (one group, the whole sample): "header · in 480 of 500 messages · 4 distinct values · purity 97.6 %" (or entropy).
 */
function detail(s: PreviewSuggestion): string {
  if (s.labelFrom != null) {
    const parts = [`${s.source} · in ${fmtCount(s.present)} of ${fmtCount(s.groupSize)} messages`,
      `${fmtCount(s.distinct)} distinct ${s.distinct === 1 ? 'value' : 'values'}`]
    if (s.purity != null) parts.push(`purity ${(Math.floor(s.purity * 1000) / 10).toFixed(1)} %`)
    else if (s.entropy != null) parts.push(`entropy ${s.entropy.toFixed(2)}`)
    return parts.join(' · ')
  }
  const parts = [`${s.source} · in ${fmtCount(s.present)} of ${fmtCount(s.groupSize)} ${s.group} messages`,
    `${fmtCount(s.distinct)} distinct ${s.distinct === 1 ? 'id' : 'ids'}`]
  if (s.agreesWith) parts.push(`agrees with matcher ${s.agreesWith.ordinal + 1}`)
  return parts.join(' · ')
}

/**
 * Spec 6.2: server suggestions with Accept (adds the rule at once) / Edit (into the add row) / Dismiss (remembered per
 * browser, topic and type).
 */
export function SuggestionsPanel({ topic, scope, suggestions, truncated, capped = false, readOnly = false, onAccept, onEdit }: {
  topic: string
  scope: string
  suggestions: PreviewSuggestion[]
  /** `suggestionsTruncated`: skipped, under 1 s of the budget was left. */
  truncated: boolean
  /** `suggestionsCapped`: a candidate cap dropped fields, so a suggestion may be missing (a hint, not a warning). */
  capped?: boolean
  readOnly?: boolean
  onAccept(s: PreviewSuggestion): void
  onEdit(s: PreviewSuggestion): void
}) {
  const key = dismissedKey(topic, scope)
  const [state, setState] = useState(() => ({ key, ids: readDismissed(key) }))
  const dismissed = state.key === key ? state.ids : readDismissed(key)
  if (state.key !== key) setState({ key, ids: dismissed })
  const seen = new Set<string>()
  const shown = suggestions.filter(s => {
    const id = idOf(s)
    if (dismissed.includes(id) || seen.has(id)) return false
    seen.add(id)
    return true
  })
  const dismiss = (s: PreviewSuggestion) => {
    const next = [...dismissed, idOf(s)]
    setState({ key, ids: next })
    try {
      localStorage.setItem(key, JSON.stringify(next))
    } catch {
      // storage unavailable: dismissed for this page only
    }
  }
  return (
    <section className="re-panel" aria-label="Suggested">
      <h3 className="re-section-label">Suggested</h3>
      {truncated && <div className="rl-stat">Suggestions skipped: the preview used most of its 10 s budget.</div>}
      {capped && <div className="rl-stat">Some fields weren't examined, so a suggestion may be missing.</div>}
      {shown.length === 0 && !truncated && <div className="re-muted">No suggestions for this sample.</div>}
      {shown.length > 0 && (
        <ul className="re-suggestions">
          {shown.map(s => {
            const name = nameOf(s)
            return (
              <li key={idOf(s)} className="re-suggestion">
                <code className="rl-expr">{name}</code>
                <div className="rl-stat">{detail(s)}</div>
                <div className="re-suggestion-actions">
                  <Button size="sm" variant="secondary" aria-label={`Accept ${name}`} disabled={readOnly} onClick={() => onAccept(s)}>Accept</Button>
                  <Button size="sm" variant="ghost" aria-label={`Edit ${name}`} disabled={readOnly} onClick={() => onEdit(s)}>Edit</Button>
                  <Button size="sm" variant="ghost" aria-label={`Dismiss ${name}`} onClick={() => dismiss(s)}>Dismiss</Button>
                </div>
              </li>
            )
          })}
        </ul>
      )}
    </section>
  )
}
