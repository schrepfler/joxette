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
  it('keeps the unavailable status when a bucket arrives; only `available` clears it', () => {
    renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {} }))
    const es = FakeEventSource.latest()

    act(() => es.emit('unavailable', { detail: 'down' }))
    act(() => es.emit('bucket', { series: 'other||10', t: '2026-12-05T10:00:00Z', value: 1, min: null, max: null }))
    expect(telemetryStatusStore.state.available).toBe(false)

    act(() => es.emit('available', {}))
    expect(telemetryStatusStore.state.available).toBe(true)
  })

  describe('a connection that closed for good', () => {
    beforeEach(() => { vi.useFakeTimers() })
    afterEach(() => { vi.useRealTimers() })

    it('reopens with capped exponential backoff and resets after an open', () => {
      const onReconnect = vi.fn()
      const { result, unmount } = renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {}, onReconnect }))
      act(() => FakeEventSource.latest().open())

      act(() => FakeEventSource.latest().fail(true))
      expect(result.current.connected).toBe(false)
      act(() => { vi.advanceTimersByTime(999) })
      expect(FakeEventSource.instances).toHaveLength(1)
      act(() => { vi.advanceTimersByTime(1) })
      expect(FakeEventSource.instances).toHaveLength(2)          // after 1 s

      act(() => FakeEventSource.latest().fail(true))
      act(() => { vi.advanceTimersByTime(1999) })
      expect(FakeEventSource.instances).toHaveLength(2)
      act(() => { vi.advanceTimersByTime(1) })
      expect(FakeEventSource.instances).toHaveLength(3)          // after 2 s

      act(() => FakeEventSource.latest().open())                 // success resets the backoff
      expect(onReconnect).toHaveBeenCalledTimes(1)
      expect(result.current.connected).toBe(true)
      act(() => FakeEventSource.latest().fail(true))
      act(() => { vi.advanceTimersByTime(1000) })
      expect(FakeEventSource.instances).toHaveLength(4)

      for (let i = 0; i < 10; i++) {                             // many failures: delay caps at 30 s
        act(() => FakeEventSource.latest().fail(true))
        act(() => { vi.advanceTimersByTime(30_000) })
      }
      expect(FakeEventSource.instances).toHaveLength(14)

      act(() => FakeEventSource.latest().fail(true))
      unmount()
      act(() => { vi.advanceTimersByTime(60_000) })
      expect(FakeEventSource.instances).toHaveLength(14)         // timer cleared on cleanup
    })

    it('does not reopen by hand while the browser is still retrying', () => {
      renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {} }))
      act(() => FakeEventSource.latest().fail())
      act(() => { vi.advanceTimersByTime(60_000) })
      expect(FakeEventSource.instances).toHaveLength(1)
    })
  })
})
