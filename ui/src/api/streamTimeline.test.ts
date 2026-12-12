import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  dimKeyOf, encodeFilter, NotFoundError, queryParams, serverDimmed, streamEventsQueryId, streamQueryId, streamTimelineApi,
  StreamUnavailableError, type FilterChip, type StreamQueryParams, type StreamSource,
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
    expect(queryParams({ ...q, source: { kind: 'entityType', type: 'order' } }, false)[0]).toEqual(['entityType', 'order'])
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

  it('sends keep, sorted, on density only, and puts it in the density query id', async () => {
    const fetchFn = mockFetch(200, { from: '', to: '', stepSeconds: 60, lanesBy: 'topic', colourBy: null, lanes: [], other: null })
    await streamTimelineApi.density(q, 0, 60_000, 60, undefined, ['b', 'a,c', 'a'])
    expect(new URL(String(fetchFn.mock.calls[0][0])).searchParams.getAll('keep')).toEqual(['a', 'a,c', 'b'])
    await streamTimelineApi.density(q, 0, 60_000, 60)
    expect(new URL(String(fetchFn.mock.calls[1][0])).searchParams.has('keep')).toBe(false)
    mockFetch(200, { events: [], cursor: null, hasMore: false })
    await streamTimelineApi.events(q, 0, 1000, {})
    expect(new URL(String((fetch as unknown as { mock: { calls: unknown[][] } }).mock.calls[0][0])).searchParams.has('keep')).toBe(false)

    expect(streamQueryId(q, true, [])).toBe(streamQueryId(q, true))
    expect(streamQueryId(q, true, ['b', 'a'])).toBe(streamQueryId(q, true, ['a', 'b']))
    expect(streamQueryId(q, true, ['a'])).not.toBe(streamQueryId(q, true))
    expect(JSON.parse(streamQueryId(q, true, ['b', 'a'])).keep).toEqual(['a', 'b'])
    expect(streamQueryId(q, false, ['a'])).toBe(streamQueryId(q))   // events and follow never carry keep
    expect(streamEventsQueryId(q)).not.toContain('keep')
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

  it('sends only chips to the server like hide chips, and they are part of the query id', () => {
    const withOnly: StreamQueryParams = { ...q, hide: [...q.hide, { mode: 'only', key: 'messageType', value: 'OrderPaid' }] }
    expect(queryParams(withOnly, false)).toContainEqual(['filter', 'only:messageType:OrderPaid'])
    expect(streamQueryId(withOnly)).not.toBe(streamQueryId(q))
    expect(streamQueryId({ ...withOnly, hide: [...withOnly.hide].reverse() })).toBe(streamQueryId(withOnly))
    expect(new URL(streamTimelineApi.followUrl(withOnly)).searchParams.getAll('filter'))
      .toEqual(['hide:json:$.note:a,b', 'only:messageType:OrderPaid'])
  })
})

describe('server-judged dim chips', () => {
  const dimA: FilterChip = { mode: 'dim', key: 'json:$.deep.code', value: 'C1' }
  const dimB: FilterChip = { mode: 'dim', key: 'header:region', value: 'eu' }
  const withDims: StreamQueryParams = { ...q, hide: [...q.hide, dimA, dimB] }

  it('sends dim chips as dim=<key>:<value> to events and follow, never to density', async () => {
    expect(queryParams(withDims, false, true)).toEqual([
      ['topics', 'orders,payments'], ['lanesBy', 'topic'], ['colourBy', 'header:__TypeId__'],
      ['filter', 'hide:json:$.note:a,b'], ['dim', 'json:$.deep.code:C1'], ['dim', 'header:region:eu'],
    ])
    expect(new URL(streamTimelineApi.followUrl(withDims)).searchParams.getAll('dim')).toEqual(['json:$.deep.code:C1', 'header:region:eu'])
    const fetchFn = mockFetch(200, { events: [], cursor: null, hasMore: false })
    await streamTimelineApi.events(withDims, 0, 1000, {})
    expect(new URL(String(fetchFn.mock.calls[0][0])).searchParams.getAll('dim')).toEqual(['json:$.deep.code:C1', 'header:region:eu'])
    mockFetch(200, { from: '', to: '', stepSeconds: 60, lanesBy: 'topic', colourBy: null, lanes: [], other: null })
    await streamTimelineApi.density(withDims, 0, 1000, 60)
    const densityUrl = new URL(String((fetch as unknown as { mock: { calls: unknown[][] } }).mock.calls[0][0]))
    expect(densityUrl.searchParams.has('dim')).toBe(false)
  })

  it('gives events and follow their own key with the sorted dim chips; density keeps its key', () => {
    expect(streamEventsQueryId(withDims)).not.toBe(streamEventsQueryId(q))
    expect(streamEventsQueryId({ ...withDims, hide: [...withDims.hide].reverse() })).toBe(streamEventsQueryId(withDims))
    expect(streamEventsQueryId({ ...withDims, hide: [...q.hide, { ...dimA, value: 'C2' }, dimB] })).not.toBe(streamEventsQueryId(withDims))
    expect(streamQueryId(withDims, true)).toBe(streamQueryId(q, true))
    expect(streamEventsQueryId({ ...q, pinned: ['other'] })).toBe(streamEventsQueryId(q))   // pinning is density's alone
  })

  it('remembers which dim chips judged each fetched event', async () => {
    const ev = { topic: 'orders', partition: 0, offset: 1, timestamp: '2026-12-06T10:00:00Z', recordedAt: '', key: null,
      messageType: null, lane: 'orders', colour: null, entity: null, preview: null, dimmed: true }
    mockFetch(200, { events: [ev], cursor: null, hasMore: false })
    const [got] = (await streamTimelineApi.events(withDims, 0, 1000, {})).events
    expect(serverDimmed(got, dimKeyOf([dimB, dimA]))).toBe(true)
    expect(serverDimmed(got, dimKeyOf([dimA]))).toBeUndefined()      // judged for other chips: the browser decides
    expect(serverDimmed({ ...ev, dimmed: undefined }, dimKeyOf([dimA]))).toBeUndefined()
    expect(serverDimmed({ ...ev, dimmed: false }, dimKeyOf([dimA]))).toBe(false)   // an event never stamped is taken as is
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

describe('range', () => {
  it.each<[StreamSource, [string, string][]]>([
    [{ kind: 'topics', topics: ['b', 'a'] }, [['topics', 'b,a']]],
    [{ kind: 'entity', type: 'order', id: 'o:1' }, [['entity', 'order:o:1']]],
    [{ kind: 'entityType', type: 'order' }, [['entityType', 'order']]],
  ])('asks /timeline/range for %j', async (source, params) => {
    const fetchFn = mockFetch(200, { from: '2026-12-01T00:00:00Z', to: null })
    await expect(streamTimelineApi.range(source)).resolves.toEqual({ from: '2026-12-01T00:00:00Z', to: null })
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.pathname).toMatch(/\/timeline\/range$/)
    expect([...u.searchParams]).toEqual(params)
  })

  it('a 503 marks the stream unavailable, like the other reads Fit stands in for', async () => {
    mockFetch(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'timed out' })
    await expect(streamTimelineApi.range({ kind: 'topics', topics: ['a'] })).rejects.toThrow(StreamUnavailableError)
    expect(streamStatusStore.state.available).toBe(false)
  })

  it('a 404 is a NotFoundError', async () => {
    mockFetch(404, { detail: 'no topic' })
    await expect(streamTimelineApi.range({ kind: 'topics', topics: ['a'] })).rejects.toThrow(NotFoundError)
  })
})

describe('fields and values', () => {
  it('asks /timeline/values with hide and only chips, never dim ones', async () => {
    const fetch = mockFetch(200, { values: [] })
    await streamTimelineApi.values({ kind: 'topics', topics: ['orders'] },
      [{ mode: 'only', key: 'topic', value: 'orders' }, { mode: 'dim', key: 'partition', value: '1' }], 'messageType', 0, 1000, {})
    expect(new URL(fetch.mock.calls[0][0]).searchParams.getAll('filter')).toEqual(['only:topic:orders'])
  })

  it('asks /timeline/fields for a source and window', async () => {
    const fetchFn = mockFetch(200, { paths: [], entityTypes: ['order'], messageTypes: false, sampled: 0 })
    const r = await streamTimelineApi.fields({ kind: 'topics', topics: ['b', 'a'] }, 0, 1000, 500)
    expect(r.entityTypes).toEqual(['order'])
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.pathname).toMatch(/\/timeline\/fields$/)
    expect([...u.searchParams]).toEqual([['topics', 'b,a'], ['from', new Date(0).toISOString()], ['to', new Date(1000).toISOString()], ['sample', '500']])
  })

  it('asks /timeline/values with the dimension, prefix, limit and hide chips only', async () => {
    const fetchFn = mockFetch(200, { values: [{ value: 'PAID', count: 3 }] })
    const r = await streamTimelineApi.values({ kind: 'entity', type: 'order', id: 'o1' },
      [{ mode: 'hide', key: 'topic', value: 'x' }, { mode: 'dim', key: 'topic', value: 'y' }], 'json:$.status', 0, 1000, { prefix: 'P', limit: 20 })
    expect(r).toEqual([{ value: 'PAID', count: 3 }])
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.searchParams.get('entity')).toBe('order:o1')
    expect(u.searchParams.get('dim')).toBe('json:$.status')
    expect(u.searchParams.get('prefix')).toBe('P')
    expect(u.searchParams.get('limit')).toBe('20')
    expect(u.searchParams.getAll('filter')).toEqual(['hide:topic:x'])
  })

  it('does not mark the stream unavailable when a suggestion read times out', async () => {
    mockFetch(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'timed out' })
    await expect(streamTimelineApi.fields({ kind: 'topics', topics: ['a'] }, 0, 1, 1)).rejects.toThrow(StreamUnavailableError)
    expect(streamStatusStore.state.available).toBe(true)
  })

  it('does not mark the stream available on a successful suggestion read', async () => {
    streamStatusStore.setState(() => ({ available: false, detail: 'x' }))
    mockFetch(200, { values: [] })
    await streamTimelineApi.values({ kind: 'topics', topics: ['a'] }, [], 'topic', 0, 1, {})
    expect(streamStatusStore.state.available).toBe(false)
  })
})

describe('headerKeys', () => {
  it('asks /timeline/header-keys for a source, window, search and limit, without touching availability', async () => {
    streamStatusStore.setState(() => ({ available: false, detail: 'x' }))
    const body = { keys: [{ key: 'status-code', present: 1, distinct: 2, sampleValues: ['200'] }], sampled: 5 }
    const fetchFn = mockFetch(200, body)
    await expect(streamTimelineApi.headerKeys({ kind: 'entityType', type: 'order' }, 0, 1000, { q: 'sta', limit: 20 }))
      .resolves.toEqual(body)
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.pathname).toMatch(/\/timeline\/header-keys$/)
    expect([...u.searchParams]).toEqual([
      ['entityType', 'order'], ['from', new Date(0).toISOString()], ['to', new Date(1000).toISOString()], ['q', 'sta'], ['limit', '20'],
    ])
    expect(streamStatusStore.state.available).toBe(false)
  })

  it('leaves q out without search text, and a timeout does not mark the stream unavailable', async () => {
    const fetchFn = mockFetch(200, { keys: [], sampled: 0 })
    await streamTimelineApi.headerKeys({ kind: 'topics', topics: ['a'] }, 0, 1, {})
    expect(new URL(String(fetchFn.mock.calls[0][0])).searchParams.has('q')).toBe(false)
    mockFetch(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'timed out' })
    await expect(streamTimelineApi.headerKeys({ kind: 'topics', topics: ['a'] }, 0, 1, {})).rejects.toThrow(StreamUnavailableError)
    expect(streamStatusStore.state.available).toBe(true)
  })
})

describe('cancelling abandoned reads', () => {
  const src: StreamSource = { kind: 'topics', topics: ['a'] }

  /** GETs stay pending until their signal aborts (or `respond` is called); cancel POSTs answer `cancelResult`. */
  function pendingFetch(cancelResult: () => Promise<Response> = async () => new Response(null, { status: 204 })) {
    let respond: (body: unknown) => void = () => {}
    const fn = vi.fn((_href: string, init?: RequestInit) => {
      if (init?.method === 'POST') return cancelResult()
      return new Promise<Response>((resolve, reject) => {
        respond = (body) => resolve(new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } }))
        init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')))
      })
    })
    vi.stubGlobal('fetch', fn)
    return { fn, respond: (body: unknown) => respond(body) }
  }

  const requestIdOf = (href: string) => new URL(href).searchParams.get('requestId')
  const cancels = (fn: ReturnType<typeof vi.fn>) => fn.mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === 'POST')

  it('sendsARequestIdWithASignal, as a query parameter and no custom header', async () => {
    const { fn, respond } = pendingFetch()
    const pending = streamTimelineApi.range(src, new AbortController().signal)
    respond({ from: null, to: null })
    await pending
    const [href, init] = fn.mock.calls[0] as [string, RequestInit]
    expect(requestIdOf(href)).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/)
    expect([...new Headers(init.headers).keys()]).toEqual(['accept'])
  })

  it('abortSendsOneKeepaliveCancelPost', async () => {
    const { fn } = pendingFetch()
    const ctrl = new AbortController()
    const pending = streamTimelineApi.density(q, 0, 60_000, 60, ctrl.signal)
    const id = requestIdOf(fn.mock.calls[0][0] as string)
    ctrl.abort()
    await expect(pending).rejects.toThrow()
    const sent = cancels(fn)
    expect(sent).toHaveLength(1)
    const [href, init] = sent[0] as [string, RequestInit]
    expect(new URL(href).pathname).toBe(`/v1/timeline/requests/${id}/cancel`)
    expect(init.method).toBe('POST')
    expect(init.keepalive).toBe(true)
    expect(init.body).toBeUndefined()
    expect(init.headers).toBeUndefined()
  })

  it('noCancelAfterTheResponse', async () => {
    const { fn, respond } = pendingFetch()
    const ctrl = new AbortController()
    const pending = streamTimelineApi.range(src, ctrl.signal)
    respond({ from: null, to: null })
    await expect(pending).resolves.toEqual({ from: null, to: null })
    ctrl.abort()
    expect(cancels(fn)).toHaveLength(0)
  })

  it('noRequestIdWithoutASignal', async () => {
    const { fn, respond } = pendingFetch()
    const pending = streamTimelineApi.range(src)
    respond({ from: null, to: null })
    await pending
    expect(requestIdOf(fn.mock.calls[0][0] as string)).toBeNull()
    expect(cancels(fn)).toHaveLength(0)
  })

  it('the request id never changes the query id', () => {
    expect(streamQueryId(q)).toBe(streamQueryId({ ...q }))
    expect(streamQueryId(q)).not.toContain('requestId')
  })

  it('an aborted /record or /matchers read sends no requestId and posts no cancel', async () => {
    const ev = {
      topic: 'orders', partition: 1, offset: 7, timestamp: '2026-12-06T10:00:00Z', recordedAt: '', key: null,
      messageType: null, lane: 'orders', colour: null, entity: null, preview: null,
    }
    const { fn } = pendingFetch()
    const recordCtrl = new AbortController()
    const record = streamTimelineApi.eventRecord(ev, src, recordCtrl.signal)
    const matchersCtrl = new AbortController()
    const matchers = streamTimelineApi.matchers(['a'], 'order', matchersCtrl.signal)
    expect(requestIdOf(fn.mock.calls[0][0] as string)).toBeNull()
    expect(requestIdOf(fn.mock.calls[1][0] as string)).toBeNull()
    recordCtrl.abort()
    matchersCtrl.abort()
    await expect(record).rejects.toThrow()
    await expect(matchers).rejects.toThrow()
    expect(cancels(fn)).toHaveLength(0)
  })

  it.each([
    ['density', (s: AbortSignal) => streamTimelineApi.density(q, 0, 60_000, 60, s)],
    ['events', (s: AbortSignal) => streamTimelineApi.events(q, 0, 1, {}, s)],
    ['values', (s: AbortSignal) => streamTimelineApi.values(src, [], 'partition', 0, 1, {}, s)],
    ['range', (s: AbortSignal) => streamTimelineApi.range(src, s)],
    ['fields', (s: AbortSignal) => streamTimelineApi.fields(src, 0, 1, 10, s)],
    ['header-keys', (s: AbortSignal) => streamTimelineApi.headerKeys(src, 0, 1, {}, s)],
  ])('%s is cancellable', async (_name, read) => {
    const { fn } = pendingFetch()
    const ctrl = new AbortController()
    const pending = read(ctrl.signal)
    expect(requestIdOf(fn.mock.calls[0][0] as string)).not.toBeNull()
    ctrl.abort()
    await expect(pending).rejects.toThrow()
    expect(cancels(fn)).toHaveLength(1)
  })

  it('swallows a failing cancel', async () => {
    const unhandled = vi.fn()
    process.on('unhandledRejection', unhandled)
    try {
      const { fn } = pendingFetch(() => Promise.reject(new TypeError('network down')))
      const ctrl = new AbortController()
      const pending = streamTimelineApi.values(src, [], 'partition', 0, 1, {}, ctrl.signal)
      ctrl.abort()
      await expect(pending).rejects.toThrow()
      expect(cancels(fn)).toHaveLength(1)
      await new Promise((r) => setTimeout(r, 0))
      expect(unhandled).not.toHaveBeenCalled()
    } finally {
      process.off('unhandledRejection', unhandled)
    }
  })
})
