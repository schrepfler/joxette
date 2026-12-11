// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { configApi } from '../../api/client'
import { streamTimelineApi, type StreamSource } from '../../api/streamTimeline'
import { matcherDisplay, unknownMatcher, useIndexReads, useMatcherLabels } from './matcherLabels'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const wrapper = () => {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}
const labels = new Map([['fixture', new Map([['12', 'marketSet'], ['7', '#2']])]])

describe('matcherDisplay', () => {
  it.each([
    ['matcher:fixture', '12', 'marketSet'],
    ['matcher:fixture', '7', '#2'],
    ['matcher:fixture', '99', '#?99'],
    ['matcher:order', '1', '#?1'],
    ['matcher:fixture', '(none)', '(none)'],
    ['entity:fixture', '12', '12'],
    ['topic', 'orders', 'orders'],
  ])('%s %s shows %s', (dimension, value, shown) => expect(matcherDisplay(labels, dimension, value)).toBe(shown))

  it('names the unknown id', () => expect(unknownMatcher('5')).toBe('#?5'))
})

describe('useMatcherLabels', () => {
  const source: StreamSource = { kind: 'topics', topics: ['b', 'a'] }

  it('asks once per type for the source topics, and shows ids until the answer arrives', async () => {
    const spy = vi.spyOn(streamTimelineApi, 'matchers').mockResolvedValue({
      type: 'fixture', matchers: [{ id: 12, name: 'marketSet', ordinal: 0, label: 'marketSet' }] })
    const { result } = renderHook(() => useMatcherLabels(source, ['matcher:fixture', 'matcher:fixture', 'topic', null]), { wrapper: wrapper() })
    expect(result.current('matcher:fixture', '12')).toBe('12')
    await waitFor(() => expect(result.current('matcher:fixture', '12')).toBe('marketSet'))
    expect(result.current('matcher:fixture', '13')).toBe('#?13')
    expect(result.current('matcher:fixture', '(none)')).toBe('(none)')
    expect(result.current('topic', 'x')).toBe('x')
    expect(spy).toHaveBeenCalledTimes(1)
    expect(spy.mock.calls[0].slice(0, 2)).toEqual([['b', 'a'], 'fixture'])
  })

  it('shows ids as unknown when the label read fails', async () => {
    vi.spyOn(streamTimelineApi, 'matchers').mockRejectedValue(new Error('503'))
    const { result } = renderHook(() => useMatcherLabels(source, ['matcher:fixture']), { wrapper: wrapper() })
    await waitFor(() => expect(result.current('matcher:fixture', '12')).toBe('#?12'))
  })

  it.each([
    ['no matcher dimension', source as StreamSource | null, ['topic']],
    ['an entity source', { kind: 'entity', type: 'order', id: '1' } as StreamSource, ['matcher:fixture']],
    ['no source', null, ['matcher:fixture']],
  ])('asks nothing for %s', (_n, src, dims) => {
    const spy = vi.spyOn(streamTimelineApi, 'matchers')
    const { result } = renderHook(() => useMatcherLabels(src, dims), { wrapper: wrapper() })
    expect(result.current('matcher:fixture', '12')).toBe('12')
    expect(spy).not.toHaveBeenCalled()
  })
})

describe('useIndexReads', () => {
  it.each([
    [{ enabled: true, readEnabled: true }, true],
    [{ enabled: true, readEnabled: false }, false],
    [{ enabled: false, readEnabled: true }, false],
    [undefined, false],
  ])('index %j: %s', async (index, expected) => {
    const spy = vi.spyOn(configApi, 'getRuntime').mockResolvedValue({ deployment: { index }, domain: {} } as never)
    const { result } = renderHook(() => useIndexReads(), { wrapper: wrapper() })
    expect(result.current).toBe(false)
    await waitFor(() => expect(spy).toHaveBeenCalled())
    await act(async () => { await Promise.resolve() })
    if (expected) await waitFor(() => expect(result.current).toBe(true))
    else expect(result.current).toBe(false)
  })
})
