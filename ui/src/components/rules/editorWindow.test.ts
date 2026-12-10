import { describe, expect, it } from 'vitest'
import { DEFAULT_SPAN_MS } from '../../stores/timeWindow'
import { EDITOR_DEFAULT_SPAN_MS, editorWindow } from './editorWindow'

const NOW = Date.UTC(2026, 11, 10, 12)
const HOUR = 3_600_000

describe('editorWindow', () => {
  it.each([
    ['a fixed app window', { live: false, from: NOW - 5 * HOUR, to: NOW - HOUR, spanMs: 4 * HOUR }, null, { from: NOW - 5 * HOUR, to: NOW - HOUR }],
    ['a live span the user chose', { live: true, from: null, to: null, spanMs: 6 * HOUR }, null, { from: NOW - 6 * HOUR, to: NOW }],
    ['the default live span: last 24 h', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }, null,
      { from: NOW - EDITOR_DEFAULT_SPAN_MS, to: NOW }],
    ['…clipped to the recorded range', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS },
      { from: new Date(NOW - 3 * HOUR).toISOString(), to: new Date(NOW).toISOString() }, { from: NOW - 3 * HOUR, to: NOW }],
    ['…and never wider than 24 h', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS },
      { from: new Date(NOW - 90 * 24 * HOUR).toISOString(), to: null }, { from: NOW - EDITOR_DEFAULT_SPAN_MS, to: NOW }],
  ] as const)('%s', (_n, state, range, expected) => {
    expect(editorWindow(state, range, NOW)).toEqual(expected)
  })
})
