import type { FieldType, IdSource, LabelFrom } from '../api/ruleEditor'

/** Spec 5.2: the editor's client-side draft of one ordered rule list, as pure data and a reducer. */
export type RuleSource = IdSource
/** Declared once, in the API module; re-exported for the editor code. */
export type { FieldType, LabelFrom }

export interface DraftRule {
  /** Client-only stable key: `id:<id>` / `name:<name>` for stored rules, a random one for added rules. */
  key: string
  /** Stored id; absent for a rule added in this draft (indexed fields: none, the name is the identity). */
  id?: number
  /** Entity matcher Name / tagging label / field name. */
  name: string | null
  labelFrom?: LabelFrom
  source: RuleSource
  expression: string | null
  type?: FieldType
  origin: 'stored' | 'added'
}

export interface Draft { baseVersion: string; base: DraftRule[]; rules: DraftRule[] }

export type NewRule = Omit<DraftRule, 'key' | 'origin' | 'id'>
export type RulePatch = Partial<Pick<DraftRule, 'name' | 'labelFrom' | 'source' | 'expression' | 'type'>>

export type DraftAction =
  | { type: 'add'; rule: NewRule; at?: number; key?: string }
  | { type: 'edit'; key: string; patch: RulePatch }
  | { type: 'delete'; key: string }
  | { type: 'undoDelete'; key: string }
  | { type: 'move'; key: string; to: number }
  | { type: 'discard' }
  /** After a save or "Load theirs": the stored list becomes base and draft. */
  | { type: 'reset'; baseVersion: string; base: DraftRule[] }
  /** "Review" / "Keep mine": a new base, the draft kept (see rebaseOnto). */
  | { type: 'replace'; draft: Draft }

let counter = 0
export function newKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  counter += 1
  return `k${counter}`
}

export const newDraft = (baseVersion: string, base: DraftRule[]): Draft => ({ baseVersion, base, rules: base })

const clamp = (n: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, n))
const norm = (s: string | null | undefined): string | null => (s == null || s.trim() === '' ? null : s.trim())
const expr = (r: DraftRule): string | null => (r.source === 'key' ? null : norm(r.expression))

/** Same stored values: names compare trimmed (empty = none), expressions trimmed, key rules ignore the expression. */
export function sameRule(a: DraftRule, b: DraftRule): boolean {
  return norm(a.name) === norm(b.name) && (a.labelFrom ?? 'literal') === (b.labelFrom ?? 'literal') && a.source === b.source
    && expr(a) === expr(b) && (a.type ?? null) === (b.type ?? null)
}

export function draftReducer(d: Draft, a: DraftAction): Draft {
  switch (a.type) {
    case 'add': {
      const rule: DraftRule = { ...a.rule, key: a.key ?? newKey(), origin: 'added' }
      const rules = [...d.rules]
      rules.splice(a.at == null ? rules.length : clamp(a.at, 0, rules.length), 0, rule)
      return { ...d, rules }
    }
    case 'edit':
      return { ...d, rules: d.rules.map(r => (r.key === a.key ? lockType(d, { ...r, ...a.patch }) : r)) }
    case 'delete':
      return { ...d, rules: d.rules.filter(r => r.key !== a.key) }
    case 'undoDelete': {
      if (d.rules.some(r => r.key === a.key)) return d
      const i = d.base.findIndex(r => r.key === a.key)
      if (i < 0) return d
      const rules = [...d.rules]
      rules.splice(Math.min(i, rules.length), 0, d.base[i])
      return { ...d, rules }
    }
    case 'move': {
      const from = d.rules.findIndex(r => r.key === a.key)
      if (from < 0) return d
      const to = clamp(a.to, 0, d.rules.length - 1)
      if (to === from) return d
      const rules = [...d.rules]
      const [moved] = rules.splice(from, 1)
      rules.splice(to, 0, moved)
      return { ...d, rules }
    }
    case 'discard':
      return { ...d, rules: d.base }
    case 'reset':
      return newDraft(a.baseVersion, a.base)
    case 'replace':
      return a.draft
  }
}

export function isDirty(d: Draft): boolean {
  return d.rules.length !== d.base.length || d.rules.some((r, i) => r.key !== d.base[i].key || !sameRule(r, d.base[i]))
}

/** added / edited / moved (relative order of the stored rules changed) or null. */
export function rowMarker(d: Draft, r: DraftRule): 'added' | 'edited' | 'moved' | null {
  const b = d.base.find(x => x.key === r.key)
  if (r.origin === 'added' || !b) return 'added'
  if (!sameRule(r, b)) return 'edited'
  const kept = d.rules.filter(x => x.origin === 'stored').map(x => x.key)
  const baseKept = d.base.filter(x => kept.includes(x.key)).map(x => x.key)
  return kept.indexOf(r.key) !== baseKept.indexOf(r.key) ? 'moved' : null
}

/** A field name as the backend compares it: trimmed, case-insensitive (`sportId` and `sportid` are one field). */
const fieldName = (s: string | null | undefined): string | null => norm(s)?.toLowerCase() ?? null

/**
 * Indexed fields: a stored field under its stored name (again, e.g. renamed back after a retype) has its stored type,
 * so a locked row never carries a type the user can't change back. Other kinds have no type: unchanged.
 */
function lockType(d: Draft, r: DraftRule): DraftRule {
  const b = d.base.find(x => x.key === r.key)
  if (r.origin !== 'stored' || !b || b.type === undefined || fieldName(b.name) !== fieldName(r.name) || r.type === b.type) return r
  return { ...r, type: b.type }
}

/** Indexed fields: stored fields still under their stored name (compared case-insensitively) keep their type locked (spec 10). */
export function lockedFieldTypes(d: Draft): Set<string> {
  const out = new Set<string>()
  for (const r of d.rules) {
    const b = d.base.find(x => x.key === r.key)
    if (r.origin === 'stored' && b && fieldName(b.name) === fieldName(r.name)) out.add(r.key)
  }
  return out
}

/** Indexed fields renamed in the draft (a case-only change is not a rename): a rename is delete + add (readers see a new field). */
export function renamedFields(d: Draft): DraftRule[] {
  return d.rules.filter(r => {
    const b = d.base.find(x => x.key === r.key)
    return r.origin === 'stored' && b != null && fieldName(b.name) !== fieldName(r.name)
  })
}

export const removedRules = (d: Draft): DraftRule[] => d.base.filter(b => !d.rules.some(r => r.key === b.key))

export function changeCount(d: Draft): number {
  return d.rules.filter(r => rowMarker(d, r) !== null).length + removedRules(d).length
}

/** Spec 8: only names changed (same rules, same order): no routing change, a one-line confirmation. */
export function isRenameOnly(d: Draft): boolean {
  if (d.rules.length !== d.base.length || !isDirty(d)) return false
  return d.rules.every((r, i) => r.key === d.base[i].key && sameRule({ ...r, name: d.base[i].name }, d.base[i]))
}

export function renames(d: Draft): { from: string | null; to: string | null; position: number }[] {
  const out: { from: string | null; to: string | null; position: number }[] = []
  d.rules.forEach((r, i) => {
    const b = d.base.find(x => x.key === r.key)
    if (b && norm(b.name) !== norm(r.name)) out.push({ from: norm(b.name), to: norm(r.name), position: i + 1 })
  })
  return out
}

/** Keeps the draft on their list: stored rules whose key is gone from theirs are sent again without an id. */
export function rebaseOnto(d: Draft, baseVersion: string, theirs: DraftRule[]): { draft: Draft; recreated: DraftRule[] } {
  const theirKeys = new Set(theirs.map(r => r.key))
  const recreated: DraftRule[] = []
  const rules = d.rules.map(r => {
    if (r.origin !== 'stored' || theirKeys.has(r.key)) return r
    const again: DraftRule = { ...r, id: undefined, key: newKey(), origin: 'added' }
    recreated.push(again)
    return again
  })
  return { draft: { baseVersion, base: theirs, rules }, recreated }
}

export const draftStorageKey = (kind: string, topic: string, scope?: string): string =>
  `joxette:rule-draft:${kind}:${topic}${scope ? `:${scope}` : ''}`

/** The draft survives a reload (sessionStorage, spec 5.2); storage can be missing or full, so every access is guarded. */
const SOURCES_OK = ['key', 'value', 'header']
export const LABEL_FROMS: readonly LabelFrom[] = ['literal', 'value', 'firstKey']
export const FIELD_TYPES: readonly FieldType[] = ['string', 'long', 'double', 'boolean', 'timestamp']
/** Absent (older drafts, other kinds) or one of `allowed`. */
const absentOr = (v: unknown, allowed: readonly string[]) => v == null || (typeof v === 'string' && allowed.includes(v))
const validRule = (r: unknown): boolean => {
  if (r == null || typeof r !== 'object') return false
  const x = r as Record<string, unknown>
  return typeof x.key === 'string' && SOURCES_OK.includes(x.source as string) && (x.origin === 'stored' || x.origin === 'added')
    && (x.name == null || typeof x.name === 'string') && (x.expression == null || typeof x.expression === 'string')
    && absentOr(x.labelFrom, LABEL_FROMS) && absentOr(x.type, FIELD_TYPES)
}

/** True when the draft was persisted. */
export function saveDraft(key: string, d: Draft): boolean {
  try {
    sessionStorage.setItem(key, JSON.stringify(d))
    return true
  } catch {
    // storage full or unavailable: the draft lives in memory only
    return false
  }
}

export function loadDraft(key: string): Draft | null {
  try {
    const raw = sessionStorage.getItem(key)
    if (!raw) return null
    const d = JSON.parse(raw) as Draft
    if (d == null || typeof d.baseVersion !== 'string' || !Array.isArray(d.base) || !Array.isArray(d.rules)
      || !d.base.every(validRule) || !d.rules.every(validRule)) {
      clearDraft(key)
      return null
    }
    return d
  } catch {
    return null
  }
}

export function clearDraft(key: string): void {
  try {
    sessionStorage.removeItem(key)
  } catch {
    // nothing stored
  }
}
