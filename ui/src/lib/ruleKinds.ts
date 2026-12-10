import type { MatcherConfig } from '../api/client'
import type { EntityMatcherEntry, PreviewRequestBody } from '../api/ruleEditor'
import type { DraftRule, RuleSource } from './ruleDraft'

export type RuleKindId = 'entity' | 'tagging' | 'fields'

export interface RuleIssue {
  key: string
  field: 'name' | 'source' | 'expression' | 'type' | 'labelFrom' | 'list'
  message: string
  severity: 'error' | 'warning'
}

/** Spec 5.1: what differs between the three rule lists; the editor, list and preview are generic over it. */
export interface RuleKind {
  id: RuleKindId
  noun: string
  nounPlural: string
  cap: number
  /** The editor's own preview candidate is exactly its list. */
  candidate(rules: DraftRule[]): Partial<PreviewRequestBody>
  fromStored(stored: unknown[]): DraftRule[]
  toEntries(rules: DraftRule[]): unknown[]
  label(rule: DraftRule, index: number): string
  validate(rules: DraftRule[]): RuleIssue[]
}

export const HEADER_NAME = /^[A-Za-z0-9._-]{1,128}$/
export const SOURCES: RuleSource[] = ['value', 'header', 'key']

const trimmed = (s: string | null | undefined): string | null => (s == null || s.trim() === '' ? null : s.trim())

/** The backend's field name for a matcher issue, as `errors[].field` of a preview/PUT problem (e.g. `entities.fixture[1].idExpression`). */
export const matcherFieldPath = (type: string, index: number, field: 'expression' | 'source' | 'name'): string =>
  `entities.${type}[${index}].${{ expression: 'idExpression', source: 'idSource', name: 'messageType' }[field]}`

export const issuesFor = (issues: RuleIssue[], key: string): RuleIssue[] => issues.filter(i => i.key === key)

/** Expression presence, duplicates ("never reached: same as #n") and the cap, shared by matchers and tagging rules. */
export function validateOrdered(rules: DraftRule[], cap: number, noun: string, identity: (r: DraftRule) => string,
  scope = ''): RuleIssue[] {
  const issues: RuleIssue[] = []
  if (rules.length > cap) {
    issues.push({ key: '', field: 'list', message: `at most ${cap} ${noun}s${scope}`, severity: 'error' })
  }
  const first = new Map<string, number>()
  rules.forEach((r, i) => {
    if (r.source !== 'key' && trimmed(r.expression) == null && r.labelFrom !== 'firstKey') {
      issues.push({ key: r.key, field: 'expression', message: `an expression is required for source ${r.source}`, severity: 'error' })
      return
    }
    if (r.source === 'header' && !HEADER_NAME.test(trimmed(r.expression) ?? '')) {
      issues.push({ key: r.key, field: 'expression', message: 'header names are usually [A-Za-z0-9._-]{1,128}', severity: 'warning' })
    }
    const id = identity(r)
    const seen = first.get(id)
    if (seen != null) {
      issues.push({ key: r.key, field: 'expression', message: `never reached: same as #${seen + 1}`, severity: 'error' })
    } else {
      first.set(id, i)
    }
  })
  return issues
}

const matcherIdentity = (r: DraftRule) => `${r.source}\u0000${r.source === 'key' ? '' : trimmed(r.expression) ?? ''}`

/** Entity matchers of one (type, topic) pair; `type` is the editor's entity type. */
export function entityMatcherKind(type: string): RuleKind {
  return {
    id: 'entity',
    noun: 'matcher',
    nounPlural: 'matchers',
    cap: 32,
    candidate: rules => ({
      entities: {
        [type]: rules.map(r => ({
          ...(r.id != null ? { id: r.id } : {}),
          messageType: trimmed(r.name),
          idSource: r.source,
          idExpression: r.source === 'key' ? null : trimmed(r.expression),
        })),
      },
    }),
    fromStored: stored => (stored as MatcherConfig[]).map(m => ({
      key: `id:${m.id}`,
      id: m.id,
      name: m.messageType ?? null,
      source: m.idSource as RuleSource,
      expression: m.idExpression ?? null,
      origin: 'stored' as const,
    })),
    toEntries: rules => rules.map((r): EntityMatcherEntry => {
      const name = trimmed(r.name)
      return {
        ...(r.id != null ? { id: r.id } : {}),
        ...(name ? { messageType: name } : {}),
        idSource: r.source,
        idExpression: r.source === 'key' ? null : trimmed(r.expression),
      }
    }),
    label: (r, i) => trimmed(r.name) ?? `#${i + 1}`,
    validate: rules => {
      const issues = validateOrdered(rules, 32, 'matcher', matcherIdentity, ' per entity type and topic')
      for (const r of rules) {
        const e = r.source === 'value' ? trimmed(r.expression) : null
        if (e && /\.\.|\*|\?\(|,/.test(e)) {
          issues.push({ key: r.key, field: 'expression', severity: 'warning',
            message: 'checked for conflicts on a sample of messages at ingest (1 in joxette.index.conflict-sample-every)' })
        }
      }
      return issues
    },
  }
}
