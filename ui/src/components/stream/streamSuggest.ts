import { cassettesApi } from '../../api/client'
import { clock } from './streamDraw'
import { parseDimension } from './streamUrlState'
import {
  LOW_CARDINALITY, type FieldsResponse, type FilterKey, type HeaderKey, type LaneDimension,
} from '../../api/streamTimeline'

/** One suggestion in a {@link StreamCombobox} list. */
export interface ComboOption { value: string; label?: string; hint?: string; group?: string; mark?: string }
/**
 * Values of `dim` starting with `prefix`, in the current source, hide chips and window. `scope` names the source and
 * hide chips (not the moving window): suggestion caches are keyed by it, so panels on different sources never share.
 */
export type ValueSuggest = ((dim: FilterKey, prefix: string, signal: AbortSignal) => Promise<ComboOption[]>) & { readonly scope: string }
/**
 * Header keys for the Lanes / Colour box; `text` is the search (empty: the most common keys). `scope` names the source
 * and the window to the minute: suggestion caches are keyed by it, so panels on different sources never share.
 * `sourceScope` is its source part alone: while only the window moves, the last keys stay shown until the new ones come.
 */
export type HeaderKeySuggest = ((text: string, signal: AbortSignal) => Promise<ComboOption[]>) & {
  readonly scope: string
  readonly sourceScope: string
}

/** Header keys asked for per request (the server allows 1 to 50). */
export const HEADER_KEYS_LIMIT = 20
/** The server's limit on the header key search. */
export const MAX_HEADER_KEY_QUERY = 128
/** The header-key scope holds the window to this granularity, so a live window refetches at most once a minute. */
export const HEADER_KEYS_SCOPE_MS = 60_000
/** The Colour box's label for no colour. */
export const NONE_LABEL = 'None'

const DETECTED = 'Detected fields'
const GROUP_BASIC = 'Basic'
const GROUP_ENTITY = 'Entity'
const GROUP_MATCHER = 'Matcher'
const GROUP_JSON = 'JSON paths'
const GROUP_HEADERS = 'Headers'
const ENTITY_PREFIX = 'Entity · '
const MATCHER_PREFIX = 'Matcher · '
const HEADER_PREFIX = 'Header · '
const JSON_PREFIX = 'JSON · '

/** The lane dimensions with a name of their own. `key` is a filter key only: the server rejects it as a lane. */
const BASIC_DIMENSIONS: { value: LaneDimension; label: string }[] = [
  { value: 'topic', label: 'Topic' }, { value: 'partition', label: 'Partition' }, { value: 'messageType', label: 'Message type' },
]

/** "98% · 3 values": how often a field is present and how many values it has (1000 means 1000 or more). */
const statsHint = (present: number, distinct: number) =>
  `${Math.round(present * 100)}% · ${distinct}${distinct >= 1000 ? '+' : ''} values`

/** Detected JSON paths containing `text`: low-cardinality first (a good lane), then by how often they are present. */
export function pathOptions(fields: Pick<FieldsResponse, 'paths'> | null | undefined, text: string): ComboOption[] {
  if (!fields) return []
  return fields.paths
    .filter(p => p.path.includes(text))
    .map(p => ({ p, low: p.distinct <= LOW_CARDINALITY }))
    .sort((a, b) => Number(b.low) - Number(a.low))   // stable: keeps the server's present-descending order within each group
    .map(({ p, low }) => ({ value: p.path, group: DETECTED, hint: statsHint(p.present, p.distinct), ...(low ? { mark: 'good lane' } : {}) }))
}

/** Entity ids of `type` containing `text` (case-insensitive), most recently active first. */
export async function entityOptions(type: string, text: string): Promise<ComboOption[]> {
  const page = await cassettesApi.searchEntities(type, { q: text, limit: 20, sortBy: 'lastActive' })
  return page.data.map(e => {
    const t = Date.parse(e.lastSeen)
    return { value: e.entityId, ...(Number.isFinite(t) ? { hint: `last seen ${clock(t, 'second')}` } : {}) }
  })
}

/** What the Lanes / Colour box shows for a dimension. */
export function dimensionLabel(d: LaneDimension | null): string {
  if (d === null) return NONE_LABEL
  const basic = BASIC_DIMENSIONS.find(b => b.value === d)
  if (basic) return basic.label
  if (d.startsWith('entity:')) return `${ENTITY_PREFIX}${d.slice(7)}`
  if (d.startsWith('matcher:')) return `${MATCHER_PREFIX}${d.slice(8)}`
  if (d.startsWith('header:')) return `${HEADER_PREFIX}${d.slice(7)}`
  return `${JSON_PREFIX}${d.slice(5)}`
}

/** What a Lanes or Colour box offers. */
export interface DimensionChoices {
  /** Colour: None is a choice. */
  optional: boolean
  /** Entity types offered as `entity:<type>` (Colour: only the lanes' type while lanes are an entity). */
  entityTypes: readonly string[]
  /** Entity types offered as `matcher:<type>`: empty unless the source is topics and index reads are on. Default none. */
  matcherTypes?: readonly string[]
  /** The dimension in use; an entity or matcher one stays offered even when the types do not (yet) list it. */
  current: LaneDimension | null
  fields: Pick<FieldsResponse, 'paths'> | null
}

const containing = (text: string) => {
  const t = text.trim().toLowerCase()
  return (o: ComboOption) => t === '' || o.value.toLowerCase().includes(t) || (o.label ?? '').toLowerCase().includes(t)
}

/**
 * The options computed at once from data in hand, grouped Basic, Entity, JSON paths, and filtered by a case-insensitive
 * "contains" on the label or the value. Header keys come from the server (`HeaderKeySuggest`).
 */
export function dimensionOptions(c: DimensionChoices, text: string): ComboOption[] {
  const basic: ComboOption[] = [
    ...(c.optional ? [{ value: '', label: NONE_LABEL, group: GROUP_BASIC }] : []),
    ...BASIC_DIMENSIONS.map(b => ({ value: b.value, label: b.label, group: GROUP_BASIC })),
  ]
  const entityValues = [...new Set([...c.entityTypes.map(t => `entity:${t}`), ...(c.current?.startsWith('entity:') ? [c.current] : [])])]
  const entity = entityValues.map(v => ({ value: v, label: `${ENTITY_PREFIX}${v.slice(7)}`, group: GROUP_ENTITY }))
  const matcherValues = [...new Set([...(c.matcherTypes ?? []).map(t => `matcher:${t}`), ...(c.current?.startsWith('matcher:') ? [c.current] : [])])]
  const matcher = matcherValues.map(v => ({ value: v, label: `${MATCHER_PREFIX}${v.slice(8)}`, group: GROUP_MATCHER }))
  const json = pathOptions(c.fields, '').map(o => ({ ...o, value: `json:${o.value}`, label: o.value, group: GROUP_JSON }))
  return [...basic, ...entity, ...matcher, ...json].filter(containing(text))
}

const DIMENSION_PREFIXES = ['header:', 'json:', 'entity:', 'matcher:'] as const
/** `Header:x-id` → `header:x-id`: the prefix in any case, the key, path or type after it as typed. */
const withLowerCasePrefix = (t: string) => {
  const prefix = DIMENSION_PREFIXES.find(p => t.toLowerCase().startsWith(p))
  return prefix ? prefix + t.slice(prefix.length) : t
}

export type ParsedDimension = { ok: true; value: LaneDimension | null } | { ok: false }

/**
 * Free text typed into a Lanes / Colour box: `header:<key>`, `json:<path>`, a bare `$…` path, a basic name or label
 * (any case), a shown label (`Header · <key>` …), `entity:<type>` for an offered type, and for Colour `None` or nothing.
 * The `header:` / `json:` / `entity:` prefixes are taken in any case; what follows them keeps its case.
 * Validated by {@link parseDimension}; anything else is `{ ok: false }`.
 */
export function parseDimensionText(text: string, c: Pick<DimensionChoices, 'optional' | 'entityTypes' | 'matcherTypes' | 'current'>): ParsedDimension {
  const t = text.trim()
  const lower = t.toLowerCase()
  if (c.optional && (t === '' || lower === NONE_LABEL.toLowerCase())) return { ok: true, value: null }
  const basic = BASIC_DIMENSIONS.find(b => b.value.toLowerCase() === lower || b.label.toLowerCase() === lower)
  if (basic) return { ok: true, value: basic.value }
  const raw = t.startsWith('$') ? `json:${t}`
    : t.startsWith(HEADER_PREFIX) ? `header:${t.slice(HEADER_PREFIX.length)}`
    : t.startsWith(JSON_PREFIX) ? `json:${t.slice(JSON_PREFIX.length)}`
    : t.startsWith(ENTITY_PREFIX) ? `entity:${t.slice(ENTITY_PREFIX.length)}`
    : t.startsWith(MATCHER_PREFIX) ? `matcher:${t.slice(MATCHER_PREFIX.length)}`
    : withLowerCasePrefix(t)
  const d = parseDimension(raw)
  if (d === null) return { ok: false }
  if (d.startsWith('entity:') && d !== c.current && !c.entityTypes.includes(d.slice(7))) return { ok: false }
  if (d.startsWith('matcher:') && d !== c.current && !(c.matcherTypes ?? []).includes(d.slice(8))) return { ok: false }
  return { ok: true, value: d }
}

/** Header keys as Lanes / Colour options; keys no dimension can carry (outside `[A-Za-z0-9._-]{1,128}`) are left out. */
export function headerKeyOptions(keys: readonly HeaderKey[]): ComboOption[] {
  return keys
    .filter(k => parseDimension(`header:${k.key}`) !== null)
    .map(k => ({ value: `header:${k.key}`, label: k.key, group: GROUP_HEADERS, hint: statsHint(k.present, k.distinct) }))
}

/** The texts that name something other than a header: a JSON path or entity, typed or shown, and the basic labels. */
const NOT_HEADER_PREFIXES = ['$', 'json:', 'entity:', 'matcher:', JSON_PREFIX.toLowerCase(), ENTITY_PREFIX.toLowerCase(), MATCHER_PREFIX.toLowerCase()]
const NOT_HEADER_LABELS = new Set([NONE_LABEL, ...BASIC_DIMENSIONS.map(b => b.label)])
/** The characters a header key in a dimension may hold (`parseDimension`). */
const HEADER_KEY_CHARS = /^[A-Za-z0-9._-]*$/

/**
 * The header key search for typed text: without a `header:` or `Header · ` prefix, at most the server's 128 characters.
 * Null for text that cannot be a header key (a JSON path, an entity, a basic label, characters outside
 * `[A-Za-z0-9._-]`): no search is sent for it, since a search reads every row of the window.
 */
export function headerQuery(text: string): string | null {
  const t = text.trim()
  const lower = t.toLowerCase()
  if (NOT_HEADER_LABELS.has(t) || NOT_HEADER_PREFIXES.some(p => lower.startsWith(p))) return null
  const key = (lower.startsWith('header:') ? t.slice(7) : t.startsWith(HEADER_PREFIX) ? t.slice(HEADER_PREFIX.length) : t).trim()
  return HEADER_KEY_CHARS.test(key) ? key.slice(0, MAX_HEADER_KEY_QUERY) : null
}

/** A fixed list's entries containing `text`, case-insensitively, in list order. */
export function choiceOptions(choices: readonly string[], text: string): ComboOption[] {
  const t = text.trim().toLowerCase()
  return choices.filter(c => c.toLowerCase().includes(t)).map(c => ({ value: c }))
}
