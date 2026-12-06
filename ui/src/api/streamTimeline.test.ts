import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  encodeFilter, queryParams, streamQueryId, streamTimelineApi, StreamUnavailableError,
  type StreamQueryParams,
} from './streamTimeline'
import { cassettesApi } from './client'
import { streamStatusStore } from '../stores/streamStatus'

const q: StreamQueryParams = {
  source: { kind: 'topics', topics: ['orders', 'payments'] },
  lanesBy: 'topic',
  colourBy: 'header:__TypeId__',
  hide: [{ mode: 'hide', key: 'json:$.note', value: 'a,b' }],
  pinned: ['ghost'],
}

function mockFetch(status: number, body: unknown) {
  const fn = vi.fn(async (_href: string) => new Response(JSON.stringify(body), {
    status, headers: { 'Content-Type': status >= 400 ? 'application/problem+json' : 'application/json' },
  }))
  vi.stubGlobal('fetch', fn)
  return fn
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  streamStatusStore.setState(() => ({ available: true, detail: null }))
})

describe('streamTimeline api', () => {
  it('encodes filters and the query, sending only hide chips', () => {
    expect(encodeFilter({ mode: 'hide', key: 'header:k', value: 'x:y' })).toBe('hide:header:k:x:y')
    const dims: StreamQueryParams = { ...q, hide: [...q.hide, { mode: 'dim', key: 'partition', value: '1' }] }
    expect(queryParams(dims, true)).toEqual([
      ['topics', 'orders,payments'], ['lanesBy', 'topic'], ['colourBy', 'header:__TypeId__'],
      ['filter', 'hide:json:$.note:a,b'], ['pinned', 'ghost'],
    ])
    expect(queryParams({ ...q, source: { kind: 'entity', type: 'order', id: 'o:1' }, colourBy: null }, false)).toEqual([
      ['entity', 'order:o:1'], ['lanesBy', 'topic'], ['filter', 'hide:json:$.note:a,b'],
    ])
  })

  it('gives the same id to equal queries and ignores dim chips', () => {
    const withDim = { ...q, hide: [...q.hide, { mode: 'dim' as const, key: 'partition' as const, value: '1' }] }
    expect(streamQueryId(withDim)).toBe(streamQueryId(q))
    expect(streamQueryId({ ...q, lanesBy: 'partition' })).not.toBe(streamQueryId(q))
  })

  it('requests density with an ISO window and the step', async () => {
    const fetchFn = mockFetch(200, { from: '', to: '', stepSeconds: 60, lanesBy: 'topic', colourBy: null, lanes: [], other: null })
    await streamTimelineApi.density(q, Date.UTC(2026, 11, 6, 10), Date.UTC(2026, 11, 6, 11), 60)
    const url = new URL(String(fetchFn.mock.calls[0][0]))
    expect(url.pathname).toBe('/v1/timeline/density')
    expect(url.searchParams.get('from')).toBe('2026-12-06T10:00:00.000Z')
    expect(url.searchParams.get('step')).toBe('60')
    expect(url.searchParams.getAll('filter')).toEqual(['hide:json:$.note:a,b'])
    expect(url.searchParams.getAll('pinned')).toEqual(['ghost'])
  })

  it('turns a 503 ERR_UPSTREAM_UNAVAILABLE into StreamUnavailableError and marks the store', async () => {
    mockFetch(503, { status: 503, errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'Database unavailable: stream query timed out after 10000 ms' })
    await expect(streamTimelineApi.events(q, 0, 1000, {})).rejects.toBeInstanceOf(StreamUnavailableError)
    expect(streamStatusStore.state).toEqual({ available: false, detail: 'Database unavailable: stream query timed out after 10000 ms' })
    mockFetch(200, { events: [], cursor: null, hasMore: false })
    await streamTimelineApi.events(q, 0, 1000, { limit: 10, cursor: 'c', find: 'key:k' })
    expect(streamStatusStore.state.available).toBe(true)
  })

  it('reports other problems with their detail', async () => {
    mockFetch(404, { status: 404, errorCode: 'ERR_NOT_FOUND', detail: "Topic 'nope' not found" })
    await expect(streamTimelineApi.density(q, 0, 1000, 1)).rejects.toThrow("HTTP 404: Topic 'nope' not found")
    expect(streamStatusStore.state.available).toBe(true)
  })

  it('builds the follow URL without a window', () => {
    const url = new URL(streamTimelineApi.followUrl(q))
    expect(url.pathname).toBe('/v1/timeline/follow')
    expect(url.searchParams.has('from')).toBe(false)
    expect(url.searchParams.getAll('pinned')).toEqual([])
  })

  it('ignores the order of topics, pinned values and hide chips in the id', () => {
    const a: StreamQueryParams = {
      ...q, source: { kind: 'topics', topics: ['orders', 'payments'] }, pinned: ['x', 'y'],
      hide: [{ mode: 'hide', key: 'key', value: '1' }, { mode: 'hide', key: 'partition', value: '2' }],
    }
    const b: StreamQueryParams = {
      ...a, source: { kind: 'topics', topics: ['payments', 'orders'] }, pinned: ['y', 'x'], hide: [...a.hide].reverse(),
    }
    expect(streamQueryId(b)).toBe(streamQueryId(a))
    expect(streamQueryId(b, true)).toBe(streamQueryId(a, true))
  })

  it('keeps the events key when only pinned changes, but not the density key', () => {
    const pinned = { ...q, pinned: ['ghost', 'other'] }
    expect(streamQueryId(pinned)).toBe(streamQueryId(q))
    expect(streamQueryId(pinned, true)).not.toBe(streamQueryId(q, true))
  })
})

describe('eventValue', () => {
  const ev = {
    topic: 'orders', partition: 1, offset: 7, timestamp: '2026-12-06T10:00:00.000Z', recordedAt: '', key: null,
    messageType: null, lane: 'orders', colour: null, entity: null, preview: null,
  }
  const rec = (offset: number, value: string) => ({ topic: 'orders', partition: 1, offset, value }) as never

  it('reads one topic record by partition and offset', async () => {
    const spy = vi.spyOn(cassettesApi, 'getTopicRecords').mockResolvedValue({ data: [rec(7, 'v')], hasMore: false })
    expect(await streamTimelineApi.eventValue(ev, q.source)).toBe('v')
    expect(spy).toHaveBeenCalledWith('orders', {
      partition: 1, offset_from: 7, offset_to: 7, limit: 1, from: '2026-12-06T09:59:59.000Z', to: '2026-12-06T10:00:01.000Z',
    }, undefined)
  })

  it.each([
    ['2026-12-06T10:00:00.123456Z', '2026-12-06T09:59:59.123Z', '2026-12-06T10:00:01.123Z'],
    ['2026-12-06T10:00:00.999999Z', '2026-12-06T09:59:59.999Z', '2026-12-06T10:00:01.999Z'],
  ])('bounds a topic lookup by %s to a window that holds it', async (timestamp, from, to) => {
    const spy = vi.spyOn(cassettesApi, 'getTopicRecords').mockResolvedValue({ data: [rec(7, 'v')], hasMore: false })
    await streamTimelineApi.eventRecord({ ...ev, timestamp }, q.source)
    expect(spy.mock.calls[0][1]).toMatchObject({ from, to })
  })

  it('leaves the window out for an unparsable timestamp', async () => {
    const spy = vi.spyOn(cassettesApi, 'getTopicRecords').mockResolvedValue({ data: [rec(7, 'v')], hasMore: false })
    await streamTimelineApi.eventRecord({ ...ev, timestamp: 'nope' }, q.source)
    expect(spy.mock.calls[0][1]).not.toHaveProperty('from')
  })

  it('finds an entity record on a later page', async () => {
    const spy = vi.spyOn(cassettesApi, 'getEntityRecords')
      .mockResolvedValueOnce({ data: [rec(1, 'a')], nextCursor: 'c1', hasMore: true })
      .mockResolvedValueOnce({ data: [rec(7, 'v')], hasMore: false })
    expect(await streamTimelineApi.eventValue(ev, { kind: 'entity', type: 'order', id: 'o1' })).toBe('v')
    expect(spy).toHaveBeenCalledTimes(2)
    expect(spy.mock.calls[1][2]).toMatchObject({ cursor: 'c1' })
    // Bounded to the event's millisecond (with bucket pruning on the server), like the topic lookup.
    expect(spy.mock.calls[0][2]).toMatchObject({ from: '2026-12-06T10:00:00.000Z', to: '2026-12-06T10:00:00.001Z' })
  })

  it('returns the headers with the value', async () => {
    const headers = [{ key: 'h', value: 'v1' }]
    vi.spyOn(cassettesApi, 'getTopicRecords').mockResolvedValue({ data: [{ ...(rec(7, 'v') as object), headers } as never], hasMore: false })
    expect(await streamTimelineApi.eventRecord(ev, q.source)).toEqual({ value: 'v', headers })
  })

  it('gives up after 10 pages and when pages run out', async () => {
    const entity = { kind: 'entity', type: 'order', id: 'o1' } as const
    const spy = vi.spyOn(cassettesApi, 'getEntityRecords')
      .mockResolvedValue({ data: [rec(1, 'a')], nextCursor: 'c', hasMore: true })
    expect(await streamTimelineApi.eventValue(ev, entity)).toBeNull()
    expect(spy).toHaveBeenCalledTimes(10)
    spy.mockReset().mockResolvedValue({ data: [], hasMore: false })
    expect(await streamTimelineApi.eventValue(ev, entity)).toBeNull()
    expect(spy).toHaveBeenCalledTimes(1)
  })
})
