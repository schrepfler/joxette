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

/** A group's value; numbers as sent, so two groups never look the same. */
export function groupText(value: SolGroupRow['value'], kind: SolGroupFieldKind | 'matched'): string {
  if (value === null) return NONE_TEXT
  if (typeof value === 'boolean') return value ? 'yes' : 'no'
  if (kind === 'duration' && typeof value === 'number') return durationText(value)
  // an empty text would leave the row without a name
  return value === '' ? '""' : String(value)
}

/** `n` of `of` in whole percent. */
export function percentText(n: number, of: number): string {
  if (of === 0) return NO_NUMBER
  const percent = (n / of) * 100
  return percent > 0 && percent < 1 ? '<1%' : `${Math.round(percent)}%`
}

/** A sum or average of the measure field. */
export function measureText(value: number | null, kind: SolGroupFieldKind): string {
  if (value === null) return NO_NUMBER
  return kind === 'duration' ? durationText(value) : numberText(value)
}

/** A median over `units`; there is none without units. */
export const medianText = (ms: number, units: number) => (units === 0 ? NO_NUMBER : durationText(ms))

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
