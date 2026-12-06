import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  encodeFilter, queryParams, streamQueryId, streamTimelineApi, StreamUnavailableError,
  type StreamQueryParams,
} from './streamTimeline'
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

describe('eventRecord', () => {
  const ev = {
    topic: 'orders', partition: 1, offset: 7, timestamp: '2026-12-06T10:00:00.123456Z', recordedAt: '', key: null,
    messageType: null, lane: 'orders', colour: null, entity: null, preview: null,
  }

  it('reads one record by position and its exact Kafka timestamp from /timeline/record', async () => {
    const headers = [{ key: 'h', value: 'v1' }]
    const fetchFn = mockFetch(200, { value: 'v', headers })
    expect(await streamTimelineApi.eventRecord(ev, q.source)).toEqual({ value: 'v', headers })
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.pathname).toMatch(/\/timeline\/record$/)
    expect([...u.searchParams]).toEqual([
      ['topics', 'orders,payments'], ['topic', 'orders'], ['partition', '1'], ['offset', '7'], ['at', '2026-12-06T10:00:00.123456Z'],
    ])
  })

  it('names an entity source and returns the value alone through eventValue', async () => {
    const fetchFn = mockFetch(200, { value: null, headers: null })
    expect(await streamTimelineApi.eventRecord(ev, { kind: 'entity', type: 'order', id: 'o:1' })).toEqual({ value: null, headers: [] })
    expect(new URL(String(fetchFn.mock.calls[0][0])).searchParams.get('entity')).toBe('order:o:1')
    mockFetch(200, { value: 'v', headers: [] })
    expect(await streamTimelineApi.eventValue(ev, q.source)).toBe('v')
  })

  it('returns null for a 404 and still throws other errors', async () => {
    mockFetch(404, { detail: 'No record', errorCode: 'ERR_NOT_FOUND' })
    expect(await streamTimelineApi.eventRecord(ev, q.source)).toBeNull()
    mockFetch(500, { detail: 'boom' })
    await expect(streamTimelineApi.eventRecord(ev, q.source)).rejects.toThrow('HTTP 500: boom')
  })
})
