import { describe, it, expect, beforeEach } from 'vitest'
import {
  DEFAULT_SPAN_MS, MAX_SPAN_MS, MIN_SPAN_MS, timeWindowStore, setWindow, goLive, setLiveSpan,
  resolveWindow, parseWindowSearch, applyWindowToSearch, formatSpan, URL_SPAN_BOUNDS,
} from './timeWindow'

const FROM = Date.parse('2026-12-05T10:00:00.000Z')
const TO = Date.parse('2026-12-05T11:00:00.000Z')

beforeEach(() => {
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('time window store', () => {
  it('starts live with a one hour span', () => {
    expect(resolveWindow(timeWindowStore.state, TO)).toEqual({ live: true, from: TO - DEFAULT_SPAN_MS, to: TO, spanMs: DEFAULT_SPAN_MS })
  })

  it('setWindow unpins and goLive pins again keeping the span', () => {
    setWindow(FROM, TO)
    expect(timeWindowStore.state).toEqual({ live: false, from: FROM, to: TO, spanMs: TO - FROM })

    goLive()
    expect(timeWindowStore.state).toEqual({ live: true, from: null, to: null, spanMs: TO - FROM })
  })

  it.each([
    ['wider than 90 days', TO - 2 * MAX_SPAN_MS, TO - MAX_SPAN_MS],
    ['narrower than 5 minutes', TO - 1000, TO - MIN_SPAN_MS],
  ])('clamps a window %s', (_label, from, expectedFrom) => {
    setWindow(from, TO)
    expect(timeWindowStore.state.from).toBe(expectedFrom)
    expect(timeWindowStore.state.to).toBe(TO)
  })

  it('setLiveSpan stays live and clamps', () => {
    setLiveSpan(2 * MAX_SPAN_MS)
    expect(timeWindowStore.state).toMatchObject({ live: true, spanMs: MAX_SPAN_MS })
  })
})

describe('URL format', () => {
  it.each([
    ['?from=2026-12-05T10:00:00.000Z&to=2026-12-05T11:00:00.000Z', { from: FROM, to: TO }],
    ['?from=2026-12-05T10%3A00%3A00.000Z&to=2026-12-05T11%3A00%3A00.000Z&x=1', { from: FROM, to: TO }],
    ['', null],
    ['?from=2026-12-05T10:00:00.000Z', null],
    ['?from=nope&to=2026-12-05T11:00:00.000Z', null],
    ['?from=2026-12-05T11:00:00.000Z&to=2026-12-05T10:00:00.000Z', null],
    ['?from=5&to=2026-12-05T11:00:00.000Z', null],
    ['?from=Dec%205%202026&to=2026-12-05T11:00:00.000Z', null],
    ['?from=2026-12-05T10:00:00&to=2026-12-05T11:00:00', null],
    ['?from=garbage&to=garbage', null],
    ['?from=2026-12-05T12:00:00%2B02:00&to=2026-12-05T13:00:00%2B02:00', { from: FROM, to: TO }],
    ['?from=2026-12-05T10:00Z&to=2026-12-05T11:00Z', { from: FROM, to: TO }],
  ])('parses %s', (search, expected) => {
    expect(parseWindowSearch(search)).toEqual(expected)
  })

  it('writes an unpinned window and keeps other params', () => {
    const out = applyWindowToSearch('?tab=map', { live: false, from: FROM, to: TO, spanMs: TO - FROM })
    const p = new URLSearchParams(out)
    expect(p.get('tab')).toBe('map')
    expect(p.get('from')).toBe('2026-12-05T10:00:00.000Z')
    expect(p.get('to')).toBe('2026-12-05T11:00:00.000Z')
  })

  it('keeps other raw segments byte-for-byte', () => {
    const out = applyWindowToSearch('?q=a%20b&from=x&x=%7B%7D', { live: false, from: FROM, to: TO, spanMs: TO - FROM })
    expect(out).toBe('?q=a%20b&x=%7B%7D&from=2026-12-05T10:00:00.000Z&to=2026-12-05T11:00:00.000Z')
    const same = '?q=a%20b&from=2026-12-05T10:00:00.000Z&to=2026-12-05T11:00:00.000Z&x=%7B%7D'
    expect(applyWindowToSearch(same, { live: false, from: FROM, to: TO, spanMs: TO - FROM })).toBe(same)
    expect(applyWindowToSearch('?q=a%20b&from=a&to=b', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })).toBe('?q=a%20b')
  })

  it('removes the window params when live', () => {
    expect(applyWindowToSearch('?from=a&to=b&tab=map', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })).toBe('?tab=map')
    expect(applyWindowToSearch('?from=a&to=b', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })).toBe('')
  })

  it.each([[15 * 60_000, '15m'], [3_600_000, '1h'], [24 * 3_600_000, '24h'], [7 * 86_400_000, '7d'], [90 * 86_400_000, '90d']])(
    'formats a span of %i ms as %s', (ms, label) => {
      expect(formatSpan(ms)).toBe(label)
    })
})

it('accepts a 2 s window with URL bounds but widens it to 5 min without', () => {
  setWindow(10_000, 12_000, URL_SPAN_BOUNDS)
  expect(timeWindowStore.state.spanMs).toBe(2_000)
  setWindow(10_000, 12_000)
  expect(timeWindowStore.state.spanMs).toBe(5 * 60_000)
})
