import { afterEach, describe, expect, it, vi } from 'vitest'
import { buildPreviewRequest, sampleSpec } from './previewRequest'

const candidate = { entities: { fixture: [{ idSource: 'value' as const, idExpression: '$.a' }] } }

describe('buildPreviewRequest', () => {
  it('Latest 500: newest without a window, compare and suggestions', () => {
    expect(buildPreviewRequest(candidate, { data: 'latest' }, null, { type: 'fixture' })).toEqual({
      ...candidate, compare: true, suggest: { type: 'fixture' }, sample: 500, spread: 'newest',
    })
  })

  it('Timeline window: even over the window, 2000', () => {
    const from = Date.UTC(2026, 11, 7, 9)
    const to = Date.UTC(2026, 11, 8, 9)
    expect(buildPreviewRequest(candidate, { data: 'window', from, to }, null)).toEqual({
      ...candidate, compare: true, from: '2026-12-07T09:00:00.000Z', to: '2026-12-08T09:00:00.000Z', sample: 2000, spread: 'even',
    })
  })

  it.each([
    [{ data: 'latest' } as const],
    [{ data: 'window', from: 1, to: 2 } as const],
  ])('a known sample is reused by id, without any sample spec (%j)', mode => {
    expect(buildPreviewRequest(candidate, mode, 's-1')).toEqual({ ...candidate, compare: true, sampleId: 's-1' })
  })

  it('This message: supplied, nothing sampled', () => {
    const message = { key: 'k', value: '{"a":1}', headers: [] }
    expect(buildPreviewRequest(candidate, { data: 'message', message }, 's-1')).toEqual({ ...candidate, messages: [message] })
  })

  it('specs differ per mode and window', () => {
    expect(sampleSpec({ data: 'latest' })).toBe('latest:500')
    expect(sampleSpec({ data: 'window', from: 1, to: 2 })).toBe('window:1:2:2000')
    expect(sampleSpec({ data: 'window', from: 1, to: 3 })).not.toBe(sampleSpec({ data: 'window', from: 1, to: 2 }))
  })

  it('a supplied message is keyed by a short hash, not its full text', () => {
    const message = (value: string) => ({ data: 'message' as const, message: { key: 'k', value, headers: [] } })
    const big = sampleSpec(message(`{"a":"${'x'.repeat(100_000)}"}`))
    expect(big).toMatch(/^message:[0-9a-z]+$/)
    expect(big.length).toBeLessThan(32)
    expect(sampleSpec(message('{"a":1}'))).toBe(sampleSpec(message('{"a":1}')))
    expect(sampleSpec(message('{"a":1}'))).not.toBe(sampleSpec(message('{"a":2}')))
  })
})

describe('sampleSpec of a supplied message', () => {
  afterEach(() => { vi.restoreAllMocks() })

  it('stringifies and hashes one message object once, however often it renders', () => {
    const message = { key: null, value: 'x'.repeat(1 << 20), headers: [] }
    const stringify = vi.spyOn(JSON, 'stringify')
    const first = sampleSpec({ data: 'message', message })
    expect(sampleSpec({ data: 'message', message })).toBe(first)
    expect(sampleSpec({ data: 'message', message })).toBe(first)
    expect(stringify).toHaveBeenCalledTimes(1)
    // an equal message in another object (a new handover) has the same spec
    expect(sampleSpec({ data: 'message', message: { ...message } })).toBe(first)
  })
})
