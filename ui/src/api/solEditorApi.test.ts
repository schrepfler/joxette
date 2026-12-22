import { afterEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, solRecipesApi, streamsApi, streamStreamReplay, type ReplayProgress } from './client'
import { ApiProblem } from './problem'

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })

const sse = (text: string) =>
  new Response(new ReadableStream({
    start(c) { c.enqueue(new TextEncoder().encode(text)); c.close() },
  }), { status: 200, headers: { 'Content-Type': 'text/event-stream' } })

afterEach(() => vi.unstubAllGlobals())

describe('cassettesApi.solExamplesPage', () => {
  it('posts paged mode with the cursor, a request id for the signal, and rejects a bad cursor', async () => {
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(json(200, { totalSequences: 100, pagesScanned: 1, nextCursor: 'sp1|x', examples: [] }))
      .mockResolvedValueOnce(json(400, { errorCode: 'ERR_INVALID_CURSOR', detail: 'bad' }))
    vi.stubGlobal('fetch', fetchMock)
    const ctrl = new AbortController()
    const res = await cassettesApi.solExamplesPage('order', { query: 'q', cursor: null, includeUnmatched: true }, ctrl.signal)
    const [url, init] = fetchMock.mock.calls[0]
    expect(String(url)).toMatch(/\/cassettes\/entities\/order\/sol-examples\?requestId=[0-9a-f-]{36}$/)
    expect(JSON.parse(init.body)).toEqual({ query: 'q', includeUnmatched: true, paged: true })
    expect(res.nextCursor).toBe('sp1|x')
    const err = await cassettesApi.solExamplesPage('order', { query: 'q', cursor: 'zz' }).catch((e) => e)
    expect(err).toBeInstanceOf(ApiProblem)
    expect(err.errorCode).toBe('ERR_INVALID_CURSOR')
    expect(JSON.parse(fetchMock.mock.calls[1][1].body)).toEqual({ query: 'q', cursor: 'zz', paged: true })
  })
})

describe('cassettesApi.solGroups', () => {
  it('posts the body, and an abort cancels the request on the server', async () => {
    const body = { query: 'q', maxSequences: 500, groupBy: 'plan' }
    const fetchMock = vi.fn((href: string, init?: RequestInit) => String(href).includes('/timeline/requests/')
      ? Promise.resolve(new Response(null, { status: 204 }))
      : new Promise<Response>((_, reject) => {
        init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')))
      }))
    vi.stubGlobal('fetch', fetchMock)
    const ctrl = new AbortController()
    const pending = cassettesApi.solGroups('order', body, ctrl.signal)
    const [href, init] = fetchMock.mock.calls[0]
    expect(href).toMatch(/\/cassettes\/entities\/order\/sol-groups\?requestId=[0-9a-f-]{36}$/)
    expect(JSON.parse(init!.body as string)).toEqual(body)
    ctrl.abort()
    await expect(pending).rejects.toThrow()
    const id = new URL(href).searchParams.get('requestId')
    expect(new URL(fetchMock.mock.calls[1][0]).pathname).toBe(`/v1/timeline/requests/${id}/cancel`)
  })

  it('rejects a parse error with an ApiProblem', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(json(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 3 })))
    const err = await cassettesApi.solGroups('order', { query: 'q' }).catch((e) => e)
    expect(err).toBeInstanceOf(ApiProblem)
    expect(err.position).toBe(3)
  })
})

describe('cassettesApi.solHints', () => {
  const HINTS = { sampledPerEvent: 200, events: [], eventsCut: false }
  it.each([
    [{}, ''],
    [{ from: '2026-12-01T00:00:00Z' }, 'from=2026-12-01T00%3A00%3A00Z'],
    [{ from: 'a', to: 'b' }, 'from=a&to=b'],
  ])('asks for %j', async (window, params) => {
    const fetchMock = vi.fn().mockResolvedValue(json(200, HINTS))
    vi.stubGlobal('fetch', fetchMock)
    expect(await cassettesApi.solHints('order type', window)).toEqual(HINTS)
    expect(String(fetchMock.mock.calls[0][0])).toMatch(new RegExp(`/v1/cassettes/entities/order%20type/sol-hints${params ? `\\?${params}` : ''}$`))
  })

  it('an abort cancels the request on the server; a 503 rejects', async () => {
    const fetchMock = vi.fn((href: string, init?: RequestInit) => String(href).includes('/timeline/requests/')
      ? Promise.resolve(new Response(null, { status: 204 }))
      : new Promise<Response>((_, reject) => {
        init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')))
      }))
    vi.stubGlobal('fetch', fetchMock)
    const ctrl = new AbortController()
    const pending = cassettesApi.solHints('order', { from: 'a' }, ctrl.signal)
    const id = new URL(fetchMock.mock.calls[0][0]).searchParams.get('requestId')
    expect(id).toMatch(/^[0-9a-f-]{36}$/)
    ctrl.abort()
    await expect(pending).rejects.toThrow()
    expect(new URL(fetchMock.mock.calls[1][0]).pathname).toBe(`/v1/timeline/requests/${id}/cancel`)
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(json(503, { detail: 'slow' })))
    await expect(cassettesApi.solHints('order', {})).rejects.toBeInstanceOf(ApiProblem)
  })
})

describe('cassettesApi.solExamples', () => {
  it('posts the options and passes the signal through', async () => {
    const fetchMock = vi.fn().mockResolvedValue(json(200, { totalSequences: 0, matchedSequences: 0, model: [], examples: [] }))
    vi.stubGlobal('fetch', fetchMock)
    const ctrl = new AbortController()
    await cassettesApi.solExamples('order', 'q', {
      maxSequences: 500, speed: 2, messageTypes: ['a'], params: { cap: '2s' }, signal: ctrl.signal,
    })
    const [url, init] = fetchMock.mock.calls[0]
    expect(String(url)).toMatch(/\/cassettes\/entities\/order\/sol-examples\?requestId=[0-9a-f-]{36}$/)
    expect(init.method).toBe('POST')
    expect(JSON.parse(init.body)).toEqual({ query: 'q', maxSequences: 500, speed: 2, messageTypes: ['a'], params: { cap: '2s' } })
    expect(init.signal).toBe(ctrl.signal)
  })

  /** A fetch whose GET-like preview never answers until aborted; cancel POSTs answer 204. */
  function pendingPreview() {
    const fn = vi.fn((href: string, init?: RequestInit) => {
      if (String(href).includes('/timeline/requests/')) return Promise.resolve(new Response(null, { status: 204 }))
      return new Promise<Response>((resolve, reject) => {
        init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')))
        void resolve
      })
    })
    vi.stubGlobal('fetch', fn)
    return fn
  }
  const requestIdOf = (href: string) => new URL(href).searchParams.get('requestId')
  const cancels = (fn: ReturnType<typeof vi.fn>) =>
    fn.mock.calls.filter(([href]) => String(href).includes('/timeline/requests/'))

  it('cancels an aborted preview on the server with the same request id', async () => {
    const fn = pendingPreview()
    const ctrl = new AbortController()
    const pending = cassettesApi.solExamples('order', 'q', { signal: ctrl.signal })
    const id = requestIdOf(fn.mock.calls[0][0] as string)
    expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/)

    ctrl.abort()
    await expect(pending).rejects.toThrow()

    const sent = cancels(fn)
    expect(sent).toHaveLength(1)
    const [href, init] = sent[0] as [string, RequestInit]
    expect(new URL(href).pathname).toBe(`/v1/timeline/requests/${id}/cancel`)
    expect(init.method).toBe('POST')
    expect(init.keepalive).toBe(true)
  })

  it('sends no cancel once the preview has answered, nor a request id without a signal', async () => {
    const fetchMock = vi.fn((_href: string, _init?: RequestInit) =>
      Promise.resolve(json(200, { totalSequences: 0, matchedSequences: 0, model: [], examples: [] })))
    vi.stubGlobal('fetch', fetchMock)
    const ctrl = new AbortController()
    await cassettesApi.solExamples('order', 'q', { signal: ctrl.signal })
    ctrl.abort()
    await cassettesApi.solExamples('order', 'q')

    expect(cancels(fetchMock)).toHaveLength(0)
    expect(requestIdOf(fetchMock.mock.calls[1][0] as string)).toBeNull()
  })

  it.each([
    [{ errorCode: 'ERR_SOL_PARSE', detail: "Expected '>>'", position: 12 }, 12, undefined],
    [{ errorCode: 'ERR_SOL_PARAM', detail: 'bad', param: 'cap' }, null, 'cap'],
  ])('rejects a 400 with an ApiProblem', async (body, position, param) => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(json(400, body)))
    const err = await cassettesApi.solExamples('order', 'q').catch((e) => e)
    expect(err).toBeInstanceOf(ApiProblem)
    expect(err.errorCode).toBe(body.errorCode)
    expect(err.position).toBe(position)
    expect(err.body.param).toBe(param)
  })
})

describe('streamsApi.estimate', () => {
  it('posts to replay-estimate with the speed', async () => {
    const est = { entities: 1, messages: 2, sampledEntities: 1, sampledMatched: 1, replayedMs: 5, sampled: false }
    const fetchMock = vi.fn().mockResolvedValue(json(200, est))
    vi.stubGlobal('fetch', fetchMock)
    const out = await streamsApi.estimate('s1', { from: 'a', to: 'b' }, 2)
    expect(out).toEqual(est)
    const [url, init] = fetchMock.mock.calls[0]
    expect(String(url)).toMatch(/\/streams\/s1\/replay-estimate\?speed=2$/)
    expect(JSON.parse(init.body)).toEqual({ from: 'a', to: 'b' })
  })

  it('throws an ApiProblem on failure', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(json(400, { errorCode: 'ERR_VALIDATION', detail: 'no' })))
    await expect(streamsApi.estimate('s1', {}, 1)).rejects.toBeInstanceOf(ApiProblem)
  })
})

describe('streamStreamReplay request body', () => {
  it('serialises transforms.fieldSubstitutions as an array', async () => {
    const fetchMock = vi.fn().mockResolvedValue(sse(''))
    vi.stubGlobal('fetch', fetchMock)
    await new Promise<void>((resolve) => {
      streamStreamReplay('s1', 1, {
        transforms: { restamp: true, fieldSubstitutions: [{ path: '$.id', generate: 'uuid' }, { path: '$.a', value: 'x' }] },
      }, { onProgress: () => {}, onDone: resolve, onError: () => resolve() })
    })
    const sent = JSON.parse(fetchMock.mock.calls[0][1].body)
    expect(Array.isArray(sent.transforms.fieldSubstitutions)).toBe(true)
    expect(sent.transforms.fieldSubstitutions).toEqual([{ path: '$.id', generate: 'uuid' }, { path: '$.a', value: 'x' }])
  })
})

describe('streamStreamReplay', () => {
  const run = (text: string) => new Promise<{ progress: ReplayProgress[]; error: Error | null }>((resolve) => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(sse(text)))
    const progress: ReplayProgress[] = []
    streamStreamReplay('s1', 1, {}, {
      onProgress: (p) => progress.push(p),
      onDone: () => resolve({ progress, error: null }),
      onError: (e) => resolve({ progress, error: e }),
    })
  })
  const frame = (n: number) => `data: {"status":"in_progress","targetTopic":"t","sentCount":${n},"errorCount":0}\n\n`

  it('reports progress frames then done, ignoring heartbeats', async () => {
    const r = await run(`:heartbeat\n\n${frame(1)}:heartbeat\n\n${frame(2)}`)
    expect(r.error).toBeNull()
    expect(r.progress.map((p) => p.sentCount)).toEqual([1, 2])
  })

  it('turns an error frame into onError without onProgress', async () => {
    const r = await run(`${frame(1)}event: error\ndata: {"detail":"boom","errorCode":"ERR_X"}\n\n`)
    expect(r.error?.message).toBe('boom')
    expect(r.progress.map((p) => p.sentCount)).toEqual([1])
  })
})

describe('solRecipesApi', () => {
  const body = { name: 'n', template: 'filter MATCHED', appliesTo: ['row'] }
  it.each([
    ['create', () => solRecipesApi.create({ id: 'n', ...body })],
    ['update', () => solRecipesApi.update('n', body)],
    ['remove', () => solRecipesApi.remove('n')],
  ])('%s rejects with the problem of the answer', async (_, send) => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(json(409, { detail: 'Recipe already exists: n' })))
    const err = await send().catch((e) => e)
    expect(err).toBeInstanceOf(ApiProblem)
    expect(err.status).toBe(409)
    expect(err.message).toBe('Recipe already exists: n')
  })
})
