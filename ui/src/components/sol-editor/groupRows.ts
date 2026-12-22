// Texts and row order of the Table tab.
import type { SolGroupFieldKind, SolGroupRow } from '../../api/client'
import { compactDuration } from '../stream/streamDraw'

/** The group "did it match"; no field can have this name. */
export const MATCHED_GROUP = '#matched'
export const NONE_TEXT = '(none)'
const NO_NUMBER = '—'

export type SortKey = 'value' | 'units' | 'share' | 'matched' | 'original' | 'replayed' | 'sum' | 'average'
export type SortDir = 'ascending' | 'descending'

const NUMBER = new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 })
/** Grouped by thousands, at most two decimals. */
export const numberText = (n: number) => NUMBER.format(n)

const durationText = (ms: number) => (ms < 0 ? `-${compactDuration(-ms)}` : compactDuration(ms))

/** Every part down to the millisecond, so two durations never look the same: `2h05m01.24s`. */
function exactDuration(ms: number): string {
  const seconds = Math.floor(ms / 1000)
  const fraction = String(ms % 1000).padStart(3, '0').replace(/0+$/, '')
  const parts: [number, string][] = [
    [Math.floor(seconds / 86400), 'd'], [Math.floor((seconds % 86400) / 3600), 'h'], [Math.floor((seconds % 3600) / 60), 'm'],
  ]
  let out = ''
  for (const [n, unit] of parts) if (n > 0) out += `${unit === 'm' && out ? String(n).padStart(2, '0') : n}${unit}`
  const rest = seconds % 60
  if (rest > 0 || fraction || !out) out += `${out ? String(rest).padStart(2, '0') : rest}${fraction && `.${fraction}`}s`
  return out
}

/** A group's value; numbers as sent and durations in full, so two groups never look the same. */
export function groupText(value: SolGroupRow['value'], kind: SolGroupFieldKind | 'matched'): string {
  if (value === null) return NONE_TEXT
  if (typeof value === 'boolean') return value ? 'yes' : 'no'
  if (kind === 'duration' && typeof value === 'number') return value < 0 ? `-${exactDuration(-value)}` : exactDuration(value)
  // an empty text would leave the row without a name
  return value === '' ? '""' : String(value)
}

/** `n` of `of` in whole percent; 0% and 100% only when it is none or all. */
export function percentText(n: number, of: number): string {
  if (of === 0) return NO_NUMBER
  const percent = (n / of) * 100
  if (percent > 0 && percent < 1) return '<1%'
  return n < of && percent >= 99.5 ? '>99%' : `${Math.round(percent)}%`
}

/** A sum or average of the measure field; below 1 with three significant digits, so a small one doesn't read 0. */
export function measureText(value: number | null, kind: SolGroupFieldKind): string {
  if (value === null) return NO_NUMBER
  if (kind === 'duration') return durationText(value)
  return Math.abs(value) < 1 ? String(Number(value.toPrecision(3))) : numberText(value)
}

/** A median; there is none without units that have events. */
export const medianText = (ms: number | null) => (ms === null ? NO_NUMBER : durationText(ms))

const NUMBER_TEXTS = new Set(['NaN', 'Infinity', '-Infinity'])
const isNumeric = (v: SolGroupRow['value']) =>
  typeof v !== 'string' || NUMBER_TEXTS.has(v) || (v.trim() !== '' && Number.isFinite(Number(v)))

/** Numbers by size, NaN after them. */
function compareNumbers(a: number, b: number): number {
  if (Number.isNaN(a) || Number.isNaN(b)) return Number(Number.isNaN(a)) - Number(Number.isNaN(b))
  return a < b ? -1 : a > b ? 1 : 0
}

const numberOf: Record<Exclude<SortKey, 'value'>, (r: SolGroupRow) => number | null> = {
  units: (r) => r.units,
  share: (r) => r.units,
  matched: (r) => (r.units === 0 ? null : r.matched / r.units),
  original: (r) => r.medianOriginalMs,
  replayed: (r) => r.medianReplayedMs,
  sum: (r) => r.sum,
  average: (r) => r.average,
}

/** `rows` sorted by one column: a copy, stable in both directions, rows without a value last in both. */
export function sortGroups(rows: SolGroupRow[], key: SortKey, dir: SortDir): SolGroupRow[] {
  const sign = dir === 'ascending' ? 1 : -1
  const sorted = <T>(of: (r: SolGroupRow) => T | null, compare: (a: T, b: T) => number) => [...rows].sort((x, y) => {
    const a = of(x), b = of(y)
    if (a === null || b === null) return Number(a === null) - Number(b === null)
    return sign * compare(a, b)
  })
  if (key !== 'value') return sorted(numberOf[key], compareNumbers)
  // decided for the whole column, so the order is total: a number column can hold NaN and large integers as text
  return rows.every((r) => isNumeric(r.value))
    ? sorted((r) => (r.value === null ? null : Number(r.value)), compareNumbers)
    : sorted((r) => (r.value === null ? null : String(r.value)), (a, b) => a.localeCompare(b, 'en', { numeric: true }))
}
