// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { useStreamFollow } from './useStreamFollow'
import { FakeEventSource } from '../test/fakeEventSource'
import { streamStatusStore } from '../stores/streamStatus'

beforeEach(() => {
  FakeEventSource.install()
  vi.useFakeTimers()
})
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
  streamStatusStore.setState(() => ({ available: true, detail: null }))
})

describe('useStreamFollow', () => {
  it('parses events, lane-status and status, and reconnects with backoff', async () => {
    const onEvent = vi.fn()
    const onLaneStatus = vi.fn()
    const onReconnect = vi.fn()
    const { result, unmount } = renderHook(() => useStreamFollow('http://x/follow', { onEvent, onLaneStatus, onReconnect }))
    const first = FakeEventSource.latest()
    act(() => first.open())
    expect(result.current.connected).toBe(true)
    act(() => first.emit('event', { topic: 'a', partition: 0, offset: 1 }))
    expect(onEvent).toHaveBeenCalledWith(expect.objectContaining({ topic: 'a', offset: 1 }))
    act(() => first.emit('lane-status', { topic: 'a', state: 'paused' }))
    expect(onLaneStatus).toHaveBeenCalledWith({ topic: 'a', state: 'paused' })
    act(() => first.emit('unavailable', { detail: 'Database unavailable: boom' }))
    expect(streamStatusStore.state).toEqual({ available: false, detail: 'Database unavailable: boom' })
    act(() => first.emit('available', {}))
    expect(streamStatusStore.state.available).toBe(true)
    expect(onReconnect).toHaveBeenCalledTimes(1)

    act(() => first.fail(true))
    expect(result.current.connected).toBe(false)
    await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
    const second = FakeEventSource.latest()
    expect(second).not.toBe(first)
    act(() => second.open())
    expect(onReconnect).toHaveBeenCalledTimes(2)
    unmount()
    expect(second.closed).toBe(true)
  })

  it('opens nothing without a URL', () => {
    renderHook(() => useStreamFollow(null, { onEvent: vi.fn(), onLaneStatus: vi.fn(), onReconnect: vi.fn() }))
    expect(FakeEventSource.instances).toHaveLength(0)
  })

  it('backs off 1 s, 2 s, 4 s when the browser gives up, resets on open and stops after unmount', async () => {
    const h = { onEvent: vi.fn(), onLaneStatus: vi.fn(), onReconnect: vi.fn() }
    const { unmount } = renderHook(() => useStreamFollow('http://x/follow', h))
    act(() => FakeEventSource.latest().fail(true))                       // e.g. a 400, 409 or proxy 502
    await act(async () => { await vi.advanceTimersByTimeAsync(999) })
    expect(FakeEventSource.instances).toHaveLength(1)
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    expect(FakeEventSource.instances).toHaveLength(2)
    act(() => FakeEventSource.latest().fail(true))
    await act(async () => { await vi.advanceTimersByTimeAsync(1999) })
    expect(FakeEventSource.instances).toHaveLength(2)
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    expect(FakeEventSource.instances).toHaveLength(3)
    act(() => FakeEventSource.latest().open())                           // reset
    act(() => FakeEventSource.latest().fail(true))
    await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
    expect(FakeEventSource.instances).toHaveLength(4)
    act(() => FakeEventSource.latest().fail(true))                       // timer pending
    unmount()
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000) })
    expect(FakeEventSource.instances).toHaveLength(4)
  })

  it('only the available event clears the unavailable banner; a URL change clears the pending reopen', async () => {
    const h = { onEvent: vi.fn(), onLaneStatus: vi.fn(), onReconnect: vi.fn() }
    const { rerender } = renderHook((p: { url: string }) => useStreamFollow(p.url, h), { initialProps: { url: 'http://x/a' } })
    const es = FakeEventSource.latest()
    act(() => es.emit('unavailable', { detail: 'down' }))
    act(() => es.emit('event', { topic: 'a', partition: 0, offset: 1 }))
    act(() => es.emit('lane-status', { topic: 'a', state: 'paused' }))
    expect(streamStatusStore.state.available).toBe(false)
    act(() => es.fail(true))
    rerender({ url: 'http://x/b' })
    expect(FakeEventSource.instances).toHaveLength(2)
    await act(async () => { await vi.advanceTimersByTimeAsync(5000) })
    expect(FakeEventSource.instances).toHaveLength(2)                    // the old reopen never fired
    expect(FakeEventSource.latest().url).toBe('http://x/b')
  })
})
