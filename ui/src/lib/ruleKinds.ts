import type { MatcherConfig } from '../api/client'
import type {
  EntityMatcherEntry, IndexedFieldConfig, PreviewFieldEntry, PreviewRequestBody, PreviewTaggingRuleEntry, TaggingRule, TaggingRuleEntry,
} from '../api/ruleEditor'
import type { DraftRule, FieldType, LabelFrom, RuleSource } from './ruleDraft'
import { FIELD_NAME, FIELD_PATH_MAX_STEPS, JSON_PATH, pathSteps } from './rulePaths'

export { FIELD_NAME }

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

/** TaggingLabels.LABEL: what a `value` / `firstKey` rule's extracted label must be (literal labels are only required non-blank, spec 9.1). */
export const TAGGING_LABEL = /^[A-Za-z0-9._:/-]{1,128}$/

/** ConfigRepository.taggingIdentity: source, expression (none for key and firstKey) and label source, whatever the labels. */
const taggingIdentity = (r: DraftRule) => {
  const from = r.labelFrom ?? 'literal'
  const expression = r.source === 'key' || from === 'firstKey' ? '' : trimmed(r.expression) ?? ''
  return `${r.source}\u0000${expression}\u0000${from}`
}

/** A key rule's expression is sent as is (ignored by evaluation, but part of the stored list and its version). */
const taggingExpression = (r: DraftRule, from: LabelFrom): string | null =>
  from === 'firstKey' ? null : r.source === 'key' ? r.expression : trimmed(r.expression)

/** Message tagging rules of one topic (spec 9). */
export function taggingKind(): RuleKind {
  return {
    id: 'tagging',
    noun: 'rule',
    nounPlural: 'rules',
    cap: 32,
    candidate: rules => ({
      messageTypes: rules.map((r): PreviewTaggingRuleEntry => {
        const from = r.labelFrom ?? 'literal'
        return {
          ...(r.id != null ? { id: r.id } : {}),
          messageType: from === 'literal' ? trimmed(r.name) : null,
          labelFrom: from,
          idSource: r.source,
          idExpression: taggingExpression(r, from),
        }
      }),
    }),
    fromStored: stored => (stored as TaggingRule[]).map(r => ({
      key: `id:${r.id}`, id: r.id, name: r.messageType ?? null, labelFrom: r.labelFrom ?? 'literal',
      source: r.idSource, expression: r.idExpression ?? null, origin: 'stored' as const,
    })),
    toEntries: rules => rules.map((r): TaggingRuleEntry => {
      const from = r.labelFrom ?? 'literal'
      const name = from === 'literal' ? trimmed(r.name) : null
      return {
        ...(r.id != null ? { id: r.id } : {}),
        ...(name ? { messageType: name } : {}),
        labelFrom: from,
        idSource: r.source,
        idExpression: taggingExpression(r, from),
      }
    }),
    label: (r, i) => {
      const from = r.labelFrom ?? 'literal'
      if (from === 'value') return 'label from value'
      if (from === 'firstKey') return 'first object key'
      return trimmed(r.name) ?? `#${i + 1}`
    },
    validate: rules => {
      const issues = validateOrdered(rules, 32, 'rule', taggingIdentity, ' per topic')
      for (const r of rules) {
        const from = r.labelFrom ?? 'literal'
        if (from === 'literal' && trimmed(r.name) == null) {
          issues.push({ key: r.key, field: 'name', message: 'a label is required', severity: 'error' })
        }
        if (from === 'firstKey' && r.source !== 'value') {
          issues.push({ key: r.key, field: 'source', message: 'first object key reads the value', severity: 'error' })
        }
      }
      return issues
    },
  }
}

const fieldEntry = (r: DraftRule): PreviewFieldEntry => ({
  name: trimmed(r.name) ?? '', source: r.source, expression: r.source === 'key' ? null : trimmed(r.expression),
  type: r.type ?? 'string',
})

/**
 * `joxette.index.max-members` and the entity types the topic feeds (IndexValidation: fields + entity types may not
 * exceed it, each entity type counting one).
 */
export interface FieldMembers { maxMembers: number; entityTypes: number }

/**
 * Indexed fields of one topic (spec 10); identity is the name, order is display order only. With `members` the member
 * cap is checked too (without it, the backend's 400 is the only check).
 */
export function indexedFieldKind(maxFields: number, members?: FieldMembers): RuleKind {
  return {
    id: 'fields',
    noun: 'field',
    nounPlural: 'fields',
    cap: maxFields,
    candidate: rules => ({ fields: rules.map(fieldEntry) }),
    fromStored: stored => (stored as IndexedFieldConfig[]).map(fld => ({
      key: `name:${fld.name}`, name: fld.name, source: fld.source, expression: fld.expression ?? null,
      type: fld.type as FieldType, origin: 'stored' as const,
    })),
    toEntries: rules => rules.map(fieldEntry),
    label: (r, i) => trimmed(r.name) ?? `#${i + 1}`,
    validate: rules => {
      const issues: RuleIssue[] = []
      if (rules.length > maxFields) issues.push({ key: '', field: 'list', message: `at most ${maxFields} fields`, severity: 'error' })
      if (members && rules.length + members.entityTypes > members.maxMembers) {
        issues.push({ key: '', field: 'list', severity: 'error', message: `entity types + fields may not exceed ${members.maxMembers} `
          + `(this topic feeds ${members.entityTypes} entity ${members.entityTypes === 1 ? 'type' : 'types'})` })
      }
      const names = new Map<string, number>()
      const values = new Map<string, number>()
      rules.forEach((r, i) => {
        const name = trimmed(r.name)
        if (name == null) issues.push({ key: r.key, field: 'name', message: 'a name is required', severity: 'error' })
        else if (!FIELD_NAME.test(name)) issues.push({ key: r.key, field: 'name', message: 'names match [a-z][a-zA-Z0-9_]{0,62}', severity: 'error' })
        else if (names.has(name.toLowerCase())) {
          issues.push({ key: r.key, field: 'name', message: `same name as #${names.get(name.toLowerCase())! + 1} (names compare case-insensitively)`, severity: 'error' })
        } else names.set(name.toLowerCase(), i)
        const expression = trimmed(r.expression)
        if (r.source === 'value' && (expression == null || !JSON_PATH.test(expression) || pathSteps(expression) > FIELD_PATH_MAX_STEPS)) {
          issues.push({ key: r.key, field: 'expression', message: `a $.a.b[0] path of at most ${FIELD_PATH_MAX_STEPS} steps`, severity: 'error' })
          return
        }
        if (r.source === 'header' && !HEADER_NAME.test(expression ?? '')) {
          issues.push({ key: r.key, field: 'expression', message: 'a header key matching [A-Za-z0-9._-]{1,128}', severity: 'error' })
          return
        }
        const v = `${r.source}\u0000${r.source === 'key' ? '' : expression}`
        if (values.has(v)) {
          issues.push({ key: r.key, field: 'expression', message: `same value as #${values.get(v)! + 1} under another name`, severity: 'warning' })
        } else values.set(v, i)
      })
      return issues
    },
  }
}
