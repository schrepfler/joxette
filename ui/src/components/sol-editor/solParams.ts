// Values for a query's `param` lines, tried in the editor without changing its text.

export type ParamValue = string | number | boolean
export type ParamType = 'duration' | 'integer' | 'number' | 'string' | 'boolean'
/** One `param` line; a duration's default is SOL text. */
export interface SolParam { name: string; type: ParamType; default: ParamValue }

/** What is typed for a parameter, valid or not (`true`/`false` for a boolean), and the type it was typed for. */
export interface ParamDraft { type: ParamType; text: string }
export type ParamDrafts = Record<string, ParamDraft>

export const DURATION_HINT = 'Use a duration like 2s, 5min, 1h'
const UNIT_MS: Record<string, number> = { ms: 1, s: 1000, min: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 }
const DURATION = /^\s*(-?\d+(?:\.\d+)?)\s*(ms|s|min|h|d|w)\s*$/
const NUMBER = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i

/** SOL duration text in ms, cut to whole ones as `SolParser.parseDurationLiteral` does; null when it isn't one. */
export function solDurationMs(text: string): number | null {
  const m = DURATION.exec(text)
  return m ? Math.trunc(Number(m[1]) * UNIT_MS[m[2]]) + 0 : null
}

/** `text` as a value of `p`'s type. */
export function parseParam(p: SolParam, text: string): { value: ParamValue } | { problem: string } {
  switch (p.type) {
    case 'duration': {
      const m = DURATION.exec(text)
      return m ? { value: m[1] + m[2] } : { problem: DURATION_HINT }
    }
    case 'integer': {
      if (!/^\s*[+-]?\d+\s*$/.test(text)) return { problem: 'Use a whole number' }
      const n = Number(text) + 0
      // a larger one would be sent rounded
      return Number.isSafeInteger(n) ? { value: n } : { problem: `Use a whole number up to ${Number.MAX_SAFE_INTEGER}` }
    }
    case 'number': {
      const n = NUMBER.test(text.trim()) ? Number(text) + 0 : NaN
      return Number.isFinite(n) ? { value: n } : { problem: 'Use a number' }
    }
    case 'string': return { value: text }
    case 'boolean': return { value: text === 'true' }
  }
}

/** Whether two values of a type are equal; durations by length (`60s` is `1min`). */
export function sameParamValue(type: ParamType, a: ParamValue, b: ParamValue): boolean {
  return type === 'duration' ? solDurationMs(String(a)) === solDurationMs(String(b)) : a === b
}

/** The values whose name is still declared with the same type. */
export function keepFitting<T extends { type: ParamType }>(values: Record<string, T>, params: SolParam[]): Record<string, T> {
  return Object.fromEntries(Object.entries(values)
    .filter(([name, v]) => params.some((p) => p.name === name && p.type === v.type)))
}

/**
 * The values to send for a query text whose `param` lines are `declared`: those that differ from the default there. One
 * that isn't declared is sent too: the server decides, and answers with what is. `invalid` when a declared one can't be read.
 */
export function changedValues(drafts: ParamDrafts, declared: SolParam[]): { values: Record<string, ParamValue>; invalid: boolean } {
  const values: Record<string, ParamValue> = {}
  let invalid = false
  for (const [name, { type, text }] of Object.entries(drafts)) {
    const p = declared.find((d) => d.name === name && d.type === type)
    const parsed = parseParam({ name, type, default: '' }, text)
    if ('problem' in parsed) invalid ||= p !== undefined
    else if (!p || !sameParamValue(type, parsed.value, p.default)) values[name] = parsed.value
  }
  return { values, invalid }
}

/** The first value of a declared parameter that can't be read, and why. */
export function paramProblem(drafts: ParamDrafts, declared: SolParam[]): string | null {
  for (const p of declared) {
    const draft = drafts[p.name]
    const parsed = draft?.type === p.type ? parseParam(p, draft.text) : null
    if (parsed && 'problem' in parsed) return `${p.name}: ${parsed.problem}`
  }
  return null
}

/** `values` as typed for the parameters declared; the others are left out. */
export function draftsOf(values: Record<string, ParamValue>, declared: SolParam[]): ParamDrafts {
  return Object.fromEntries(declared.filter((p) => Object.hasOwn(values, p.name))
    .map((p) => [p.name, { type: p.type, text: String(values[p.name]) }]))
}

/** The server's list with the defaults the query text has now, so that an edited default shows before the next answer. */
export function withTextDefaults(params: SolParam[], inText: SolParam[]): SolParam[] {
  return params.map((p) => inText.find((t) => t.name === p.name && t.type === p.type) ?? p)
}
