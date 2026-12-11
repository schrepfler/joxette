import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import { fmtCount, sampleLine } from '../../lib/previewModel'
import { renamedFields, type Draft, type DraftRule } from '../../lib/ruleDraft'
import type { RuleIssue } from '../../lib/ruleKinds'
import type { ShowFilter } from './PreviewMessagesTable'
import type { PreviewContext } from './RuleEditor'
import { utcTime } from './TaggingPreview'
import { SelectMessageButton, VirtualRowsTable, type RowColumn } from './VirtualRowsTable'

export interface FieldRow {
  /** The draft rule's key. */
  key: string
  name: string
  type: string
  present: number
  n: number
  skipped: Record<string, number>
  samples: string[]
  hint: string
}

/** A draft name as the preview request sends it (the kind trims it). */
const sentName = (r: DraftRule): string => (r.name ?? '').trim()

/** Spec 10, from the read rule of index spec 8.1: which fields can stand in for a timeline dimension. */
export function timelineHint(rule: DraftRule): string {
  const type = rule.type ?? 'string'
  const substitutes = rule.source === 'value' ? ['string', 'long', 'boolean'].includes(type) : type === 'string'
  return substitutes ? 'can stand in for a timeline dimension'
    : 'stored for queries, but the timeline will keep decoding this path'
}

/** Spec 7.7 for fields: per draft field, its presence, skips by reason and up to 3 distinct sample values. */
export function fieldRows(resp: PreviewResponseBody, rules: DraftRule[]): FieldRow[] {
  return rules.map(r => {
    const name = sentName(r)
    const skipped: Record<string, number> = {}
    const samples: string[] = []
    let present = 0
    for (const m of resp.messages) {
      const v = m.fields[name]
      if (v != null) {
        present += 1
        const text = JSON.stringify(v)
        if (samples.length < 3 && !samples.includes(text)) samples.push(text)
      }
      const issue = m.fieldIssues?.[name]
      if (issue) skipped[issue] = (skipped[issue] ?? 0) + 1
    }
    return { key: r.key, name, type: r.type ?? 'string', present, n: resp.messages.length, skipped, samples, hint: timelineHint(r) }
  })
}

/**
 * Preview warnings the write would refuse with 409 block their row (the backend names the field as sent and compares
 * names case-insensitively); a renamed stored field warns.
 */
export function fieldBlocking(resp: PreviewResponseBody | null, draft: Draft): RuleIssue[] {
  const issues: RuleIssue[] = []
  for (const w of resp?.warnings ?? []) {
    if (!w.field.startsWith('fields.')) continue
    const named = w.field.slice('fields.'.length).toLowerCase()
    const rule = draft.rules.find(r => sentName(r).toLowerCase() === named)
    if (rule) issues.push({ key: rule.key, field: 'type', message: w.reason, severity: 'error' })
  }
  for (const r of renamedFields(draft)) {
    issues.push({ key: r.key, field: 'name', message: `Renaming creates a new field: readers treat '${sentName(r)}' as a new field`, severity: 'warning' })
  }
  return issues
}

/** Spec 7.10 for fields: the selected message's values and skips. */
export function fieldVerdict(m: PreviewMessageResult): string[] {
  const lines = Object.entries(m.fields).map(([k, v]) => `${k} = ${JSON.stringify(v)}`)
  for (const [k, reason] of Object.entries(m.fieldIssues ?? {})) lines.push(`${k} skipped: ${reason}`)
  if (m.indexFailed) lines.push('building the metadata failed; ingest would record this message without metadata')
  return lines
}

/** The list's per-row line: "in 3 of 4 messages · skipped 1 (non_scalar 1)". */
export function fieldStats(resp: PreviewResponseBody | null, draft: Draft) {
  const stats = new Map<string, string>()
  const conflicts = new Map<string, number>()
  if (!resp) return { stats, conflicts }
  for (const row of fieldRows(resp, draft.rules)) {
    const skips = Object.entries(row.skipped)
    const total = skips.reduce((sum, [, v]) => sum + v, 0)
    stats.set(row.key, `in ${fmtCount(row.present)} of ${fmtCount(row.n)} messages`
      + (total > 0 ? ` · skipped ${fmtCount(total)} (${skips.map(([k, v]) => `${k} ${fmtCount(v)}`).join(', ')})` : ''))
  }
  return { stats, conflicts }
}

/**
 * Spec 10 caps: "7 of 16 fields · 9 of 32 members (2 entity types count one each)". IndexValidation counts each entity
 * type the topic feeds as one member; `maxMembers` null (an older `/config/runtime`) leaves the members part out.
 */
export function FieldsCounter({ fields, maxFields, maxMembers, entityTypes }: {
  fields: number; maxFields: number; maxMembers: number | null; entityTypes: number
}) {
  let text = `${fmtCount(fields)} of ${fmtCount(maxFields)} fields`
  const members = fields + entityTypes
  if (maxMembers != null) {
    text += ` · ${fmtCount(members)} of ${fmtCount(maxMembers)} members`
    if (entityTypes === 1) text += ' (1 entity type counts one)'
    else if (entityTypes > 1) text += ` (${fmtCount(entityTypes)} entity types count one each)`
  }
  const excess = Math.max(fields - maxFields, maxMembers == null ? 0 : members - maxMembers, 0)
  return (
    <>
      <div data-testid="fields-counter" className={`re-banner${excess > 0 ? ' warn' : ''}`}>{text}</div>
      {/* The count itself is not live (it changes with every add); only going over a cap is announced, once. */}
      <div aria-live="polite" className="rl-sr-only">
        {excess > 0 ? `Over the cap: remove ${excess} ${excess === 1 ? 'field' : 'fields'} to save` : ''}
      </div>
    </>
  )
}

interface FieldMessage { key: string; result: PreviewMessageResult; present: number; missing: boolean }

const SHOW: { value: ShowFilter; label: string }[] = [
  { value: 'all', label: 'all messages' }, { value: 'misses', label: 'missing a field' },
]

/** Spec 7.7/10: a per-field table instead of lanes, then the messages (all, or those missing or skipping a field). */
export function FieldsPreview({ ctx }: { ctx: PreviewContext }) {
  if (!ctx.preview) return <div className="re-panel">Loading the preview…</div>
  const rows = fieldRows(ctx.preview, ctx.draft.rules)
  const names = ctx.draft.rules.map(sentName)
  const messages: FieldMessage[] = ctx.preview.messages.map(m => {
    const present = names.filter(n => m.fields[n] != null).length
    return { key: `${m.partition}:${m.offset}`, result: m, present, missing: present < names.length || Object.keys(m.fieldIssues ?? {}).length > 0 }
  })
  const show = ctx.search.show === 'misses' ? 'misses' : 'all'
  const shown = show === 'misses' ? messages.filter(m => m.missing) : messages
  return (
    <>
      <div className="re-caption">{sampleLine(ctx.preview, ctx.mode.data, ctx.requested)}</div>
      <table className="re-table" aria-label="Indexed fields in the preview">
        <thead><tr><th scope="col">Name</th><th scope="col">Type</th><th scope="col">Present</th><th scope="col">Skipped</th><th scope="col">Sample values</th><th scope="col">Timeline</th></tr></thead>
        <tbody>
          {rows.map(r => (
            <tr key={r.key}>
              <td><code>{r.name}</code></td>
              <td>{r.type}</td>
              <td>{r.n === 0 ? '—' : `${((r.present / r.n) * 100).toFixed(0)} % (${fmtCount(r.present)} of ${fmtCount(r.n)})`}</td>
              <td>{Object.entries(r.skipped).map(([k, v]) => `${k} ${fmtCount(v)}`).join(', ') || '0'}</td>
              <td>{r.samples.join(', ')}</td>
              <td>{r.hint}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {ctx.messagesTabs(
      <div className="re-messages">
        <div className="re-toggles">
          <label className="rl-field">Show
            <select value={show} onChange={e => ctx.onSearch({ show: e.target.value as ShowFilter })}>
              {SHOW.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
            </select>
          </label>
          {/* Not a live region: it changes with every preview and filter. */}
          <span className="rl-stat">
            {shown.length === messages.length ? fmtCount(messages.length) : `${fmtCount(shown.length)} of ${fmtCount(messages.length)}`}{' '}
            {messages.length === 1 ? 'message' : 'messages'}
          </span>
        </div>
        <VirtualRowsTable rows={shown} columns={fieldColumns(names.length, ctx.selectedKey, ctx.onOpen)} selectedKey={ctx.selectedKey}
          onSelect={ctx.onSelect} ariaLabel="Previewed messages" />
      </div>
      , 'Messages')}
    </>
  )
}

function fieldColumns(fields: number, selectedKey: string | null, onSelect: (key: string) => void): RowColumn<FieldMessage>[] {
  return [
    { id: 'time', header: 'Time', cell: m => utcTime(m.result.timestamp) },
    { id: 'position', header: 'Partition:offset', cell: m => <SelectMessageButton messageKey={m.key} selected={selectedKey === m.key} onSelect={onSelect} /> },
    { id: 'present', header: 'Fields', cell: m => `${m.present} of ${fields}` },
    { id: 'skipped', header: 'Skipped', cell: m => Object.entries(m.result.fieldIssues ?? {}).map(([k, v]) => `${k}: ${v}`).join(', ') },
  ]
}
