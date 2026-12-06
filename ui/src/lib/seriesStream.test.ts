import { describe, it, expect, vi } from 'vitest'
import { SeriesStreamRegistry } from './seriesStream'

const bucket = { t: '2026-12-05T10:00:00Z', value: 1, min: null, max: null }
const noop = { onBuckets: () => {}, onGap: () => {} }

describe('SeriesStreamRegistry', () => {
  it('lists distinct keys sorted and notifies only when the key set changes', () => {
    const r = new SeriesStreamRegistry()
    const changed = vi.fn()
    r.onKeysChange(changed)

    const offB = r.register('b||10', noop)
    const offA = r.register('a||10', noop)
    const offA2 = r.register('a||10', noop)
    expect(r.keys()).toEqual(['a||10', 'b||10'])
    expect(changed).toHaveBeenCalledTimes(2)

    offA2()
    expect(changed).toHaveBeenCalledTimes(2)   // a||10 is still registered
    offA()
    offB()
    expect(r.keys()).toEqual([])
    expect(changed).toHaveBeenCalledTimes(4)
  })

  it('routes a bucket event only to its series, without the series field', () => {
    const r = new SeriesStreamRegistry()
    const a = vi.fn()
    const b = vi.fn()
    r.register('a||10', { onBuckets: a, onGap: () => {} })
    r.register('b||10', { onBuckets: b, onGap: () => {} })

    r.dispatch({ series: 'a||10', ...bucket })

    expect(a).toHaveBeenCalledWith([bucket])
    expect(b).not.toHaveBeenCalled()
  })

  it('fans a gap refetch out to every registration', () => {
    const r = new SeriesStreamRegistry()
    const g1 = vi.fn()
    const g2 = vi.fn()
    r.register('a||10', { onBuckets: () => {}, onGap: g1 })
    r.register('b||30', { onBuckets: () => {}, onGap: g2 })

    r.refetchGaps()

    expect(g1).toHaveBeenCalledTimes(1)
    expect(g2).toHaveBeenCalledTimes(1)
  })
})
