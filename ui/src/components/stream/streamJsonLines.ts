// Adapted from event-catalog/streamview (server/ui/index.html 1565-1590 at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: highlight() as pure line data (no HTML), Joxette json: chips, long arrays folded, no flags.
import type { FilterChip } from '../../api/streamTimeline'
import { tryParseValue } from '../../lib/encoding'
import { chipForJsonSelect, toJsonPath } from './streamView'

/** StreamView's token classes: key, string, number, boolean/null, punctuation. */
export type TokenKind = 'k' | 's' | 'n' | 'b' | 'p'

/** Arrays longer than this show their first ARRAY_LIMIT items and a "+N more" line. */
export const ARRAY_LIMIT = 50

export interface JsonLine {
  /** Leading spaces (two per level, as JSON.stringify(v, null, 2)). */
  indent: number
  /** The object key in front of the token; absent for array items, brackets and the root. */
  key?: string
  /** 's' / 'n' / 'b' for a scalar, 'p' for a bracket line or a "+N more" toggle. */
  kind: Exclude<TokenKind, 'k'>
  /** The token as shown: JSON.stringify of a scalar, a bracket, or "+N more" / "show fewer". */
  text: string
  /** ',' when another entry follows. */
  suffix: string
  /** Object keys stay strings; only real array indices are numbers. */
  path: (string | number)[]
  /** toJsonPath(path): null when the path is outside the server's allowlist. */
  jsonPath: string | null
  /** A scalar that can be a filter: a valid json: path and not the empty string. */
  clickable: boolean
  /** The dim chip a click adds (only when clickable). */
  chip?: FilterChip
  /** A fold toggle for the array at `path`: how many items it hides (0 once expanded). */
  more?: { id: string; hidden: number; expanded: boolean }
  /** A collapse toggle on a non-empty, non-root object or array's opening (or collapsed) line: entries it holds. */
  fold?: { id: string; size: number; collapsed: boolean }
}

/** The id of an array's fold state: its path, so a key "0" and an index 0 differ. */
export const pathId = (path: (string | number)[]): string => JSON.stringify(path)

/**
 * The lines of JSON.stringify(value, null, 2), one per line, each scalar a possible filter. A path in `collapsed` (by
 * {@link pathId}) shows as one line, `{…}  2 keys` / `[…]  3 items`.
 */
export function jsonLines(value: unknown, expanded: ReadonlySet<string> = new Set(),
  collapsed: ReadonlySet<string> = new Set()): JsonLine[] {
  const lines: JsonLine[] = []
  const punct = (indent: number, text: string, path: (string | number)[], key?: string): JsonLine =>
    ({ indent, key, kind: 'p', text, suffix: '', path, jsonPath: toJsonPath(path), clickable: false })
  const walk = (node: unknown, path: (string | number)[], indent: number, key: string | undefined, comma: string) => {
    if (node !== null && typeof node === 'object') {
      const list = Array.isArray(node)
      const entries: [string | number, unknown][] = list ? (node as unknown[]).map((item, i) => [i, item]) : Object.entries(node)
      if (entries.length === 0) {
        lines.push({ ...punct(indent, list ? '[]' : '{}', path, key), suffix: comma })
        return
      }
      const id = pathId(path)
      const foldable = path.length > 0
      if (foldable && collapsed.has(id)) {
        const size = `${entries.length} ${list ? (entries.length === 1 ? 'item' : 'items') : (entries.length === 1 ? 'key' : 'keys')}`
        lines.push({ ...punct(indent, `${list ? '[…]' : '{…}'}  ${size}`, path, key), suffix: comma,
          fold: { id, size: entries.length, collapsed: true } })
        return
      }
      lines.push({ ...punct(indent, list ? '[' : '{', path, key),
        ...(foldable ? { fold: { id, size: entries.length, collapsed: false } } : {}) })
      const open = expanded.has(id)
      const folded = list && entries.length > ARRAY_LIMIT && !open
      const shown = folded ? entries.slice(0, ARRAY_LIMIT) : entries
      shown.forEach(([k, item], i) =>
        walk(item, [...path, k], indent + 2, list ? undefined : (k as string), folded || i < entries.length - 1 ? ',' : ''))
      if (list && entries.length > ARRAY_LIMIT) {
        const hidden = folded ? entries.length - ARRAY_LIMIT : 0
        lines.push({ ...punct(indent + 2, folded ? `+${hidden} more` : 'show fewer', path), more: { id, hidden, expanded: open } })
      }
      lines.push({ ...punct(indent, list ? ']' : '}', path), suffix: comma })
      return
    }
    const kind = typeof node === 'string' ? 's' : typeof node === 'number' ? 'n' : 'b'
    const chip = chipForJsonSelect(path, node) ?? undefined
    lines.push({
      indent, key, kind, text: JSON.stringify(node) ?? String(node), suffix: comma, path,
      jsonPath: toJsonPath(path), clickable: chip !== undefined, chip,
    })
  }
  walk(value, [], 0, undefined, '')
  return lines
}

/** Every path {@link jsonLines} can collapse (non-empty objects and arrays below the root), for "Collapse all". */
export function foldablePaths(value: unknown): string[] {
  const out: string[] = []
  const walk = (node: unknown, path: (string | number)[]) => {
    if (node === null || typeof node !== 'object') return
    const entries: [string | number, unknown][] = Array.isArray(node) ? node.map((item, i) => [i, item]) : Object.entries(node)
    if (entries.length === 0) return
    if (path.length > 0) out.push(pathId(path))
    for (const [k, item] of entries) walk(item, [...path, k])
  }
  walk(value, [])
  return out
}

export type ValuePreview = { kind: 'json'; value: unknown; lines: JsonLine[] } | { kind: 'text'; text: string }

/** A record value: JSON (raw or base64) as lines; anything else (text, binary as base64) as one block. */
export function previewValue(raw: string | null, expanded: ReadonlySet<string> = new Set(),
  collapsed: ReadonlySet<string> = new Set()): ValuePreview | null {
  if (raw === null) return null
  const parsed = tryParseValue(raw)
  return parsed ? { kind: 'json', value: parsed.parsed, lines: jsonLines(parsed.parsed, expanded, collapsed) } : { kind: 'text', text: raw }
}

/** The backend's HEADER_KEY allowlist (StreamLimits). */
const HEADER_KEY = /^[A-Za-z0-9._-]{1,128}$/

/** Clicking a header adds a header:<key> chip; null for a key outside the allowlist or an empty value. */
export function chipForHeader(key: string, value: string | null): FilterChip | null {
  if (!HEADER_KEY.test(key) || value === null || value === '') return null
  return { mode: 'dim', key: `header:${key}`, value }
}

/** A value button is "on" when a dim or hide chip with the same key and value exists. */
export function chipActive(filters: FilterChip[], chip: FilterChip): boolean {
  return filters.some(c => c.key === chip.key && c.value === chip.value)
}

/** Click on a value: remove the matching chip (either mode) when one exists, otherwise add it as a dim chip. */
export function toggleValueChip(filters: FilterChip[], chip: FilterChip): FilterChip[] {
  return chipActive(filters, chip)
    ? filters.filter(c => !(c.key === chip.key && c.value === chip.value))
    : [...filters, { ...chip, mode: 'dim' }]
}

const pad = (n: number, w = 2) => String(n).padStart(w, '0')

/** Local date and time with the microseconds of an ISO timestamp (Kafka timestamps carry them). */
export function microTime(iso: string): string {
  const t = Date.parse(iso)
  if (!Number.isFinite(t)) return iso
  const d = new Date(t)
  const frac = (/\.(\d+)/.exec(iso)?.[1] ?? '').padEnd(6, '0').slice(0, 6)
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${frac}`
}
