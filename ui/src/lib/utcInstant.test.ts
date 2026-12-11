import { describe, expect, it } from 'vitest'
import { fmtUtcInstant } from './utcInstant'

describe('fmtUtcInstant', () => {
  it.each([
    ['2026-12-10T14:03:22.123456Z', '2026-12-10 14:03:22 UTC'],
    ['2026-12-10T15:03:22+01:00', '2026-12-10 14:03:22 UTC'],
    [null, '—'],
    ['not a time', '—'],
  ])('%s → %s', (iso, text) => {
    expect(fmtUtcInstant(iso)).toBe(text)
  })
})
