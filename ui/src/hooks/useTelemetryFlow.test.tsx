// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type FlowGraph } from '../api/telemetry'
import { useTelemetryFlow } from './useTelemetryFlow'
import { FakeEventSource } from '../test/fakeEventSource'

const GRAPH: FlowGraph = { from: 'a', to: 'b', nodes: [{ id: 'topic:orders', kind: 'topic', label: 'orders' }], edges: [] }

function wrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

beforeEach(() => { FakeEventSource.install() })
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('useTelemetryFlow', () => {
  it('follows /flow/stream while live', () => {
    const spy = vi.spyOn(telemetryApi, 'flow')
    const { result } = renderHook(() => useTelemetryFlow({ live: true, from: 0, to: 60_000, spanMs: 60_000 }), { wrapper: wrapper() })
    const es = FakeEventSource.latest()
    expect(es.url).toMatch(/\/v1\/telemetry\/flow\/stream$/)

    act(() => { es.open(); es.emit('flow', GRAPH) })

    expect(result.current).toMatchObject({ graph: GRAPH, live: true, connected: true })
    expect(spy).not.toHaveBeenCalled()
  })

  it('aggregates a past window with GET /flow and opens no stream', async () => {
    const spy = vi.spyOn(telemetryApi, 'flow').mockResolvedValue(GRAPH)
    const { result } = renderHook(() => useTelemetryFlow({ live: false, from: 1000, to: 5000, spanMs: 4000 }), { wrapper: wrapper() })

    await waitFor(() => expect(result.current.graph).toEqual(GRAPH))
    expect(result.current.live).toBe(false)
    expect(spy).toHaveBeenCalledWith(1000, 5000)
    expect(FakeEventSource.instances).toHaveLength(0)
  })
})

describe('useTelemetryFlow windows and gaps', () => {
  const HOUR = 3_600_000

  it('requests only the last 24 h of a longer past window and reports it', async () => {
    const spy = vi.spyOn(telemetryApi, 'flow').mockResolvedValue(GRAPH)
    const to = 100 * HOUR
    const from = to - 72 * HOUR
    const { result } = renderHook(() => useTelemetryFlow({ live: false, from, to, spanMs: to - from }), { wrapper: wrapper() })

    await waitFor(() => expect(result.current.graph).toEqual(GRAPH))
    expect(spy).toHaveBeenCalledWith(to - 24 * HOUR, to)
    expect(result.current.capped).toBe(true)
    expect(result.current.range).toEqual({ from: to - 24 * HOUR, to })
  })

  it('does not flag a window of exactly 24 h as capped', async () => {
    const spy = vi.spyOn(telemetryApi, 'flow').mockResolvedValue(GRAPH)
    const { result } = renderHook(() => useTelemetryFlow({ live: false, from: 0, to: 24 * HOUR, spanMs: 24 * HOUR }), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.graph).toEqual(GRAPH))
    expect(spy).toHaveBeenCalledWith(0, 24 * HOUR)
    expect(result.current.capped).toBe(false)
  })

  it('fills the gap with GET /flow after a reconnect, computing now inside the call', async () => {
    const spy = vi.spyOn(telemetryApi, 'flow').mockResolvedValue(GRAPH)
    const { result } = renderHook(() => useTelemetryFlow({ live: true, from: 0, to: 60_000, spanMs: 60_000 }), { wrapper: wrapper() })
    const es = FakeEventSource.latest()
    act(() => { es.open() })
    expect(spy).not.toHaveBeenCalled()
    act(() => { es.emit('available', {}) })

    await waitFor(() => expect(result.current.graph).toEqual(GRAPH))
    const [from, to] = spy.mock.calls[0]
    expect(to - from).toBe(60_000)
    expect(Math.abs(to - Date.now())).toBeLessThan(5_000)
  })
})
