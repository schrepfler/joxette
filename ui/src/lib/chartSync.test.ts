import { describe, it, expect, vi } from 'vitest'
import { ChartSyncGroup, type SyncMember, type TimeRange } from './chartSync'

class FakeMember implements SyncMember {
  range: TimeRange | null
  set = vi.fn((r: TimeRange) => { this.range = r })
  shown: number[] = []
  hidden = 0
  scrolled = 0
  constructor(range: TimeRange | null = null) { this.range = range }
  getRange() { return this.range }
  setRange(r: TimeRange) { this.set(r) }
  showCrosshairAt(t: number) { this.shown.push(t) }
  hideCrosshair() { this.hidden++ }
  scrollToRealTime() { this.scrolled++ }
}

const R = { from: 1000, to: 4600 }

describe('ChartSyncGroup', () => {
  it('propagates a user range change to the other charts and reports it once', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    const a = new FakeMember(), b = new FakeMember(), c = new FakeMember(R)
    g.register('a', a); g.register('b', b); g.register('c', c)

    g.rangeChanged('a', R)

    expect(a.set).not.toHaveBeenCalled()
    expect(b.set).toHaveBeenCalledWith(R)
    expect(c.set).not.toHaveBeenCalled()   // already showing R
    expect(onChange).toHaveBeenCalledTimes(1)
  })

  it('ignores the echo of its own propagation within the tolerance', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    g.setTolerance(10)
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)

    g.rangeChanged('a', R)
    g.rangeChanged('b', { from: R.from + 5, to: R.to - 5 })

    expect(onChange).toHaveBeenCalledTimes(1)
    expect(a.set).not.toHaveBeenCalled()
  })

  it('applies a programmatic range to every chart without reporting it', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)

    g.setRange(R)

    expect(a.set).toHaveBeenCalledWith(R)
    expect(b.set).toHaveBeenCalledWith(R)
    expect(onChange).not.toHaveBeenCalled()
    expect(g.currentRange()).toEqual(R)
  })

  it('aligns a newly registered chart to the current range', () => {
    const g = new ChartSyncGroup(() => {})
    g.setRange(R)
    const late = new FakeMember()
    g.register('late', late)
    expect(late.set).toHaveBeenCalledWith(R)
  })

  it('shares the crosshair and clears it when the pointer leaves', () => {
    const g = new ChartSyncGroup(() => {})
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)

    g.crosshairMoved('a', 1234)
    g.crosshairMoved('a', null)

    expect(a.shown).toEqual([])
    expect(b.shown).toEqual([1234])
    expect(b.hidden).toBe(1)
  })

  it('scrolls every chart to real time and stops syncing unregistered charts', () => {
    const g = new ChartSyncGroup(() => {})
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a)
    const unregister = g.register('b', b)
    unregister()

    g.scrollToRealTime()
    g.rangeChanged('a', R)

    expect(a.scrolled).toBe(1)
    expect(b.scrolled).toBe(0)
    expect(b.set).not.toHaveBeenCalled()
  })

  it('records a within-tolerance change as the new position without propagating it', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    g.setTolerance(10)
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)
    g.rangeChanged('a', R)
    const nudged = { from: R.from + 5, to: R.to - 5 }

    g.rangeChanged('b', nudged)

    expect(g.currentRange()).toEqual(nudged)
    expect(onChange).toHaveBeenCalledTimes(1)
    expect(a.set).not.toHaveBeenCalled()
  })

  it('does not treat a member clamping during propagation as user intent', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    const a = new FakeMember()
    const clamped = { from: 2000, to: 4600 }
    const b = new FakeMember()
    b.set = vi.fn(() => { b.range = clamped; g.rangeChanged('b', clamped) })   // synchronous clamp echo
    g.register('a', a); g.register('b', b)

    g.rangeChanged('a', R)
    g.setRange({ from: 0, to: 3600 })

    expect(g.currentRange()).toEqual({ from: 0, to: 3600 })
    expect(onChange).toHaveBeenCalledTimes(1)
    expect(a.set).toHaveBeenCalledTimes(1)   // only the programmatic setRange reached a
  })
})
