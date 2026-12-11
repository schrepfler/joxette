// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: shareable view state lives in URL params next to the shared from/to window.
import type { FilterChip, FilterKey, LaneDimension, StreamEvent, StreamSource } from '../../api/streamTimeline'

// StreamView's syncUrl / restoreShared (index.html 2784-2843) carry the set, range,
// filters and event; here the window stays in from/to (TimeWindowUrlSync) and the rest is below.

export interface SelectedRef { topic: string; partition: number; offset: number }

export interface StreamUrlState {
  source: StreamSource | null
  lanesBy: LaneDimension | null
  colourBy: LaneDimension | null
  filters: FilterChip[]
  pinned: string[]
  hidden: string[]
  order: string[]
  colours: Record<string, string>
  selected: SelectedRef | null
}

export const EMPTY_STREAM_URL_STATE: StreamUrlState = {
  source: null, lanesBy: null, colourBy: null, filters: [], pinned: [], hidden: [], order: [], colours: {}, selected: null,
}

// The same allowlists as the backend's StreamLimits.
const TOPIC = /^[A-Za-z0-9._-]{1,249}$/
const HEADER_KEY = /^[A-Za-z0-9._-]{1,128}$/
const JSON_PATH = /^\$(\.[A-Za-z_][A-Za-z0-9_-]{0,63}|\[[0-9]{1,4}\]){1,16}$/
// The dimension / filter key `entity:<type>` is capped like the backend's StreamLimits.ENTITY_TYPE;
// an entity source's type is validated by SchemaManager.validateEntityType, which has no cap.
const ENTITY_DIMENSION_TYPE = /^[a-z][a-z0-9_]{0,63}$/
const ENTITY_SOURCE_TYPE = /^[a-z][a-z0-9_]*$/
const HEX6 = /^[0-9a-fA-F]{6}$/
const UINT = /^\d{1,15}$/
/** A `matcher:<type>` filter value: a matcher id (the server's StreamFilter.MATCHER_ID) or `(none)`. */
const MATCHER_ID = /^[0-9]{1,19}$/

export function parseDimension(raw: string | null): LaneDimension | null {
  if (raw === null) return null
  if (raw === 'topic' || raw === 'partition' || raw === 'messageType') return raw
  if (raw.startsWith('header:') && HEADER_KEY.test(raw.slice(7))) return raw as LaneDimension
  if (raw.startsWith('json:') && JSON_PATH.test(raw.slice(5))) return raw as LaneDimension
  if (raw.startsWith('entity:') && ENTITY_DIMENSION_TYPE.test(raw.slice(7))) return raw as LaneDimension
  if (raw.startsWith('matcher:') && ENTITY_DIMENSION_TYPE.test(raw.slice(8))) return raw as LaneDimension
  return null
}

export function parseFilterKey(raw: string): FilterKey | null {
  return raw === 'key' ? 'key' : parseDimension(raw)
}

/**
 * `<mode>:<key>:<value>`; header/json keys contain one ':' of their own. The value must be non-empty, at most
 * {@link MAX_FILTER_VALUE} chars, and an integer for `partition`.
 */
export function parseFilter(raw: string): FilterChip | null {
  const first = raw.indexOf(':')
  if (first < 0) return null
  const mode = raw.slice(0, first)
  if (mode !== 'dim' && mode !== 'hide' && mode !== 'only') return null
  const rest = raw.slice(first + 1)
  const keyEnd = rest.startsWith('header:') || rest.startsWith('json:') || rest.startsWith('entity:') || rest.startsWith('matcher:')
    ? rest.indexOf(':', rest.indexOf(':') + 1) : rest.indexOf(':')
  if (keyEnd < 0) return null
  const key = parseFilterKey(rest.slice(0, keyEnd))
  const value = rest.slice(keyEnd + 1)
  if (!key || value === '' || value.length > MAX_FILTER_VALUE) return null
  // The server rejects a non-integer partition filter (400), which would fail every query on the page.
  if (key === 'partition' && !/^\d{1,10}$/.test(value)) return null
  if (key.startsWith('matcher:') && value !== '(none)' && !MATCHER_ID.test(value)) return null
  return { mode, key, value }
}

/** The server's limit on a filter value. */
export const MAX_FILTER_VALUE = 1024

export function encodeSource(s: StreamSource): string {
  return s.kind === 'topics' ? `topics:${s.topics.join(',')}` : s.kind === 'entity' ? `entity:${s.type}:${s.id}` : `entities:${s.type}`
}

export function parseSource(raw: string | null): StreamSource | null {
  if (!raw) return null
  if (raw.startsWith('topics:')) {
    const topics = raw.slice(7).split(',').map(t => t.trim()).filter(Boolean)
    if (topics.length === 0 || topics.length > 20 || !topics.every(t => TOPIC.test(t))) return null
    return { kind: 'topics', topics: [...new Set(topics)] }
  }
  if (raw.startsWith('entity:')) {
    const rest = raw.slice(7)
    const colon = rest.indexOf(':')
    if (colon <= 0 || colon === rest.length - 1) return null
    const type = rest.slice(0, colon)
    return ENTITY_SOURCE_TYPE.test(type) ? { kind: 'entity', type, id: rest.slice(colon + 1) } : null
  }
  if (raw.startsWith('entities:')) {
    const type = raw.slice(9)
    return ENTITY_SOURCE_TYPE.test(type) ? { kind: 'entityType', type } : null
  }
  return null
}

export function parseSelected(raw: string | null): SelectedRef | null {
  if (!raw) return null
  const last = raw.lastIndexOf(':')
  const mid = last > 0 ? raw.lastIndexOf(':', last - 1) : -1
  if (mid <= 0) return null
  const p = raw.slice(mid + 1, last)
  const o = raw.slice(last + 1)
  if (!UINT.test(p) || !UINT.test(o)) return null
  return { topic: raw.slice(0, mid), partition: Number(p), offset: Number(o) }
}

export const selectedRefOf = (e: Pick<StreamEvent, 'topic' | 'partition' | 'offset'>): SelectedRef =>
  ({ topic: e.topic, partition: e.partition, offset: e.offset })

function segments(search: string): string[] {
  return search.replace(/^\?/, '').split('&').filter(s => s !== '')
}

function decode(v: string): string | null {
  try {
    return decodeURIComponent(v)
  } catch {
    return null
  }
}

export const MAX_PANELS = 6
/** The manual lane order kept in a URL: at most this many lanes and this many encoded characters. */
export const MAX_ORDER_VALUES = 50
const MAX_ORDER_CHARS = 2048

function splitOrder(joined: string): string[] {
  return joined.split(',').flatMap(v => {
    const d = v === '' ? null : decode(v)
    return d ? [d] : []
  })
}

function joinOrder(order: readonly string[]): string {
  const out: string[] = []
  let chars = 0
  for (const lane of order.slice(0, MAX_ORDER_VALUES)) {
    const enc = encodeURIComponent(lane)
    chars += enc.length + 1
    if (chars > MAX_ORDER_CHARS) break
    out.push(enc)
  }
  return out.join(',')
}
const FIELDS = new Set(['src', 'lanes', 'colour', 'f', 'pin', 'hide', 'ord', 'lc', 'sel'])
const PREFIXED = /^p(\d+)\.(src|lanes|colour|f|pin|hide|ord|lc|sel)$/

/** An owned param name: `<field>` (legacy, panel 0) or `p<i>.<field>`. Null for anything else. */
function ownedParam(name: string): { panel: number | null; field: string } | null {
  if (FIELDS.has(name)) return { panel: null, field: name }
  const m = PREFIXED.exec(name)
  return m ? { panel: Number(m[1]), field: m[2] } : null
}

export function emptyStreamState(): StreamUrlState {
  return { ...EMPTY_STREAM_URL_STATE, filters: [], pinned: [], hidden: [], order: [], colours: Object.create(null) as Record<string, string> }
}

function applyField(s: StreamUrlState, field: string, value: string): void {
  switch (field) {
    case 'src': s.source = parseSource(value); break
    case 'lanes': s.lanesBy = parseDimension(value); break
    case 'colour': s.colourBy = parseDimension(value); break
    case 'f': { const f = parseFilter(value); if (f) s.filters.push(f); break }
    case 'pin': if (value) s.pinned.push(value); break
    case 'hide': if (value) s.hidden.push(value); break
    case 'ord': if (value) s.order.push(value); break
    case 'lc': {
      const hex = value.slice(0, 6)
      if (value[6] === ':' && HEX6.test(hex) && value.length > 7) s.colours[value.slice(7)] = `#${hex.toLowerCase()}`
      break
    }
    case 'sel': s.selected = parseSelected(value); break
    default: break
  }
}

/** Every panel's state. Legacy unprefixed params are panel 0 when no prefixed param exists. Panels past 6 are ignored. */
export function parsePanels(search: string): StreamUrlState[] {
  const named: { panel: number | null; field: string; value: string }[] = []
  for (const seg of segments(search)) {
    const eq = seg.indexOf('=')
    if (eq < 0) continue
    const owned = ownedParam(seg.slice(0, eq))
    const value = owned && decode(seg.slice(eq + 1))
    if (owned && value !== null) named.push({ ...owned, value })
  }
  const prefixed = named.some(n => n.panel !== null)
  const panels: StreamUrlState[] = []
  const ordCount: number[] = []
  for (const n of named) {
    const i = prefixed ? n.panel : 0
    if (i === null || i >= MAX_PANELS) continue
    while (panels.length <= i) panels.push(emptyStreamState())
    applyField(panels[i], n.field, n.value)
    if (n.field === 'ord') ordCount[i] = (ordCount[i] ?? 0) + 1
  }
  // One `ord` param is the compact form (comma-separated, each value percent-encoded); several are the legacy
  // repeated form, one lane each.
  panels.forEach((p, i) => { if (ordCount[i] === 1) p.order = splitOrder(p.order[0]) })
  panels.forEach(p => { p.order = p.order.slice(0, MAX_ORDER_VALUES) })
  return panels.length ? panels : [emptyStreamState()]
}

export function parseStreamSearch(search: string, panel = 0): StreamUrlState {
  return parsePanels(search)[panel] ?? emptyStreamState()
}

/** The owned segments for a state, in a fixed order. */
function ownedSegments(s: StreamUrlState): string[] {
  const out: string[] = []
  const add = (name: string, value: string) => out.push(`${name}=${encodeURIComponent(value)}`)
  if (s.source) add('src', encodeSource(s.source))
  if (s.lanesBy) add('lanes', s.lanesBy)
  if (s.colourBy) add('colour', s.colourBy)
  for (const f of s.filters) add('f', `${f.mode}:${f.key}:${f.value}`)
  for (const p of s.pinned) add('pin', p)
  for (const h of s.hidden) add('hide', h)
  const ord = joinOrder(s.order)
  if (ord) add('ord', ord)
  for (const [lane, colour] of Object.entries(s.colours)) add('lc', `${colour.replace(/^#/, '').toLowerCase()}:${lane}`)
  if (s.selected) add('sel', `${s.selected.topic}:${s.selected.partition}:${s.selected.offset}`)
  return out
}

const encodePanels = (panels: StreamUrlState[]) =>
  panels.slice(0, MAX_PANELS).flatMap((p, i) => ownedSegments(p).map(seg => `p${i}.${seg}`))

/**
 * Rewrites only the owned params (prefixed and legacy), after every other raw segment (kept byte-for-byte).
 * Returns `search` itself when the encoded state already equals what it holds (an unchanged legacy link stays legacy).
 */
export function applyPanelsToSearch(search: string, panels: StreamUrlState[]): string {
  const wanted = encodePanels(panels)
  if (encodePanels(parsePanels(search)).join('&') === wanted.join('&')) return search
  const kept = segments(search).filter(seg => ownedParam(seg.split('=')[0]) === null)
  kept.push(...wanted)
  return kept.length ? `?${kept.join('&')}` : ''
}

const selKey = (r: SelectedRef | null) => (r ? `${r.topic}:${r.partition}:${r.offset}` : null)

/** Writes one panel. A NEW selection there closes the others: one side panel is open at a time. */
export function applyStreamToSearch(search: string, s: StreamUrlState, panel = 0): string {
  const panels = parsePanels(search)
  while (panels.length <= panel) panels.push(emptyStreamState())
  const isNewSelection = s.selected !== null && selKey(s.selected) !== selKey(panels[panel].selected)
  panels[panel] = s
  if (isNewSelection) panels.forEach((p, i) => { if (i !== panel && p.selected) panels[i] = { ...p, selected: null } })
  return applyPanelsToSearch(search, panels)
}
