// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { useTelemetryStream } from './useTelemetryStream'
import { FakeEventSource } from '../test/fakeEventSource'
import { telemetryStatusStore } from '../stores/telemetryStatus'

beforeEach(() => {
  FakeEventSource.install()
  telemetryStatusStore.setState(() => ({ available: true, detail: null }))
})
afterEach(() => { vi.unstubAllGlobals() })

describe('useTelemetryStream', () => {
  it('delivers named events and tracks the connection', () => {
    const onEvent = vi.fn()
    const { result } = renderHook(() => useTelemetryStream('http://x/stream', { onEvent }))
    const es = FakeEventSource.latest()

    act(() => es.open())
    expect(result.current.connected).toBe(true)
    act(() => es.emit('bucket', { t: '2026-12-05T10:00:00Z', value: 1, min: null, max: null }))
    expect(onEvent).toHaveBeenCalledWith('bucket', expect.stringContaining('"value":1'))

    act(() => es.fail())
    expect(result.current.connected).toBe(false)
  })

  it('calls onReconnect on every open after the first, not on the first', () => {
    const onReconnect = vi.fn()
    renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {}, onReconnect }))
    const es = FakeEventSource.latest()

    act(() => es.open())
    expect(onReconnect).not.toHaveBeenCalled()
    act(() => { es.fail(); es.open() })
    expect(onReconnect).toHaveBeenCalledTimes(1)
  })

  it('marks telemetry unavailable, then available with a gap refetch', () => {
    const onReconnect = vi.fn()
    renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {}, onReconnect }))
    const es = FakeEventSource.latest()

    act(() => es.emit('unavailable', { detail: 'Telemetry unavailable: down' }))
    expect(telemetryStatusStore.state).toEqual({ available: false, detail: 'Telemetry unavailable: down' })

    act(() => es.emit('available', {}))
    expect(telemetryStatusStore.state.available).toBe(true)
    expect(onReconnect).toHaveBeenCalledTimes(1)
  })

  it('opens nothing for a null URL and closes on unmount', () => {
    renderHook(() => useTelemetryStream(null, { onEvent: () => {} }))
    expect(FakeEventSource.instances).toHaveLength(0)

    const { unmount } = renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {} }))
    unmount()
    expect(FakeEventSource.latest().closed).toBe(true)
  })
})
