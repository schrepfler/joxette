import { describe, expect, it } from 'vitest'
import { formatCompactRange } from './TimeWindowBar'

// Local times: the label is local, like the timeline axis.
const at = (y: number, mo: number, d: number, h: number, mi: number, s = 0) => new Date(y, mo, d, h, mi, s).getTime()

describe('formatCompactRange', () => {
  it.each([
    ['same day, whole minutes', at(2026, 11, 6, 11, 0), at(2026, 11, 6, 12, 0), 'Dec 6 11:00 – 12:00'],
    ['same day, seconds needed', at(2026, 11, 6, 11, 0, 0), at(2026, 11, 6, 11, 10, 7), 'Dec 6 11:00:00 – 11:10:07'],
    ['same day, long window drops seconds', at(2026, 11, 6, 1, 0, 3), at(2026, 11, 6, 9, 30, 7), 'Dec 6 01:00 – 09:30'],
    ['two days', at(2026, 11, 5, 5, 0), at(2026, 11, 6, 12, 0), 'Dec 5 05:00 – Dec 6 12:00'],
    ['two years', at(2025, 11, 31, 23, 0), at(2026, 0, 1, 1, 0), 'Dec 31 2025 23:00 – Jan 1 2026 01:00'],
  ])('%s', (_, from, to, expected) => {
    expect(formatCompactRange(from, to)).toBe(expected)
  })
})
