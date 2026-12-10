import type { JsonLine } from '../components/stream/streamJsonLines'
import type { FieldType } from './ruleDraft'

/** A key usable in dot notation: the server's StreamLimits.SEGMENT. */
export const SEGMENT = /^[A-Za-z_][A-Za-z0-9_-]{0,63}$/
/** The timeline's JSON path allowlist (also FieldPath's syntax), as in streamUrlState.ts. */
export const JSON_PATH = /^\$(\.[A-Za-z_][A-Za-z0-9_-]{0,63}|\[[0-9]{1,4}\]){1,16}$/
/** IndexValidation.MAX_PATH_DEPTH. */
export const FIELD_PATH_MAX_STEPS = 6
const ISO_WITH_OFFSET = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})$/
/** TopicIndexPlan.FIELD_NAME: an indexed field's name. */
export const FIELD_NAME = /^[a-z][a-zA-Z0-9_]{0,62}$/
/** FieldSuggestionsService.ENVELOPE_FIELDS. */
const ENVELOPE = new Set(['$.key', '$.headers', '$.topic', '$.partition', '$.offset', '$.timestamp'])

/** Jayway JSONPath for a JSON line's path: dot notation where every key is a SEGMENT, brackets (escaped) otherwise. */
export function jaywayPath(path: (string | number)[]): string {
  let out = '$'
  for (const step of path) {
    if (typeof step === 'number') out += `[${step}]`
    else if (SEGMENT.test(step)) out += `.${step}`
    else out += `['${step.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}']`
  }
  return out
}

/** Steps of a `$.a.b[0]` path. */
export function pathSteps(expr: string): number {
  return (expr.match(/\.[^.[\]]+|\[\d+\]/g) ?? []).length
}

/** The indexed-field expression of a line: the allowlisted path of at most 6 steps, else null (not offered). */
export function fieldPathOf(line: JsonLine): string | null {
  if (!line.jsonPath || !JSON_PATH.test(line.jsonPath)) return null
  return pathSteps(line.jsonPath) <= FIELD_PATH_MAX_STEPS ? line.jsonPath : null
}

/**
 * `GET …/fields` answers `$.value.<path>` and envelope paths: keep value paths only, strip `$.value`, keep the
 * allowlisted ones (and ≤ 6 steps for indexed fields).
 */
export function normaliseFieldSuggestions(paths: string[], mode: 'jayway' | 'field'): string[] {
  const out: string[] = []
  for (const p of paths) {
    if (ENVELOPE.has(p) || (!p.startsWith('$.value.') && !p.startsWith('$.value['))) continue
    const stripped = `$${p.slice('$.value'.length)}`
    if (!JSON_PATH.test(stripped)) continue
    if (mode === 'field' && pathSteps(stripped) > FIELD_PATH_MAX_STEPS) continue
    if (!out.includes(stripped)) out.push(stripped)
  }
  return out
}

/**
 * Spec 6.1: safe integer → long, other number → double (an integer beyond 2^53 has already lost precision in JS), true/false → boolean,
 * ISO-8601 with offset → timestamp, else string.
 */
export function proposeFieldType(value: unknown): FieldType {
  if (typeof value === 'number') return Number.isSafeInteger(value) ? 'long' : 'double'
  if (typeof value === 'boolean') return 'boolean'
  if (typeof value === 'string' && ISO_WITH_OFFSET.test(value)) return 'timestamp'
  return 'string'
}

/** Lower-camel name from the last key of the path, made valid and unique (case-insensitively) with a numeric suffix. */
export function proposeFieldName(path: (string | number)[], taken: string[]): string {
  const last = [...path].reverse().find((s): s is string => typeof s === 'string') ?? 'field'
  const words = last.split(/[^A-Za-z0-9]+/).filter(Boolean)
  let name = words.map((w, i) => (i === 0 ? w.charAt(0).toLowerCase() + w.slice(1) : w.charAt(0).toUpperCase() + w.slice(1))).join('')
  if (!/^[a-z]/.test(name)) name = `f${name}`
  name = name.slice(0, 63)
  if (!FIELD_NAME.test(name)) name = 'field'
  const lower = new Set(taken.map(t => t.toLowerCase()))
  if (!lower.has(name.toLowerCase())) return name
  for (let n = 2; ; n++) {
    const candidate = `${name.slice(0, 63 - String(n).length)}${n}`
    if (!lower.has(candidate.toLowerCase())) return candidate
  }
}

/** Spec 3.3: a peeked value is sent as text: utf8 as is; base64 decoded when the bytes are valid UTF-8, else omitted. */
export function decodePeekedValue(value: string, encoding: 'utf8' | 'base64'): { value: string | null; binary: boolean } {
  if (encoding === 'utf8') return { value, binary: false }
  try {
    const bytes = Uint8Array.from(atob(value), c => c.charCodeAt(0))
    return { value: new TextDecoder('utf-8', { fatal: true }).decode(bytes), binary: false }
  } catch {
    return { value: null, binary: true }
  }
}
