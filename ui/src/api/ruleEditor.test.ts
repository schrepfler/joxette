import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiProblem, isProblem, newPreviewSession, parseETag, PREVIEW_SESSION_HEADER, ruleEditorApi } from './ruleEditor'

function respond(status: number, body: unknown, headers: Record<string, string> = {}) {
  return new Response(body === undefined ? null : JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json', ...headers } })
}

const SID = '123e4567-e89b-12d3-a456-426614174000'

afterEach(() => vi.unstubAllGlobals())

describe('ruleEditorApi', () => {
  it.each([
    ['"abc"', 'abc'],
    ['W/"abc"', 'abc'],
    ['abc', 'abc'],
    [null, null],
  ])('parseETag(%s) = %s', (header, expected) => {
    expect(parseETag(header)).toBe(expected)
  })

  it('reads the list and its version', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, { version: 'v1', matchers: [{ id: 1, ordinal: 0, idSource: 'value', idExpression: '$.a' }] }, { ETag: '"v1"' }))
    vi.stubGlobal('fetch', fetchMock)
    const r = await ruleEditorApi.getEntityMatchers('fixture', 'feed.v1')
    expect(r).toEqual({ version: 'v1', items: [{ id: 1, ordinal: 0, idSource: 'value', idExpression: '$.a' }] })
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/entities\/fixture\/sources\/feed\.v1\/matchers$/)
  })

  it('sends If-Match quoted and takes the new version from the ETag', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, [{ id: 3, ordinal: 0, idSource: 'key', idExpression: null }], { ETag: '"v2"' }))
    vi.stubGlobal('fetch', fetchMock)
    const r = await ruleEditorApi.putEntityMatchers('fixture', 'feed', [{ idSource: 'key', idExpression: null }], 'v1')
    expect(r.version).toBe('v2')
    const init = fetchMock.mock.calls[0][1] as RequestInit
    expect((init.headers as Record<string, string>)['If-Match']).toBe('"v1"')
    expect(init.method).toBe('PUT')
  })

  it('sends no If-Match when unconditional', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, [], { ETag: '"v2"' }))
    vi.stubGlobal('fetch', fetchMock)
    await ruleEditorApi.putEntityMatchers('fixture', 'feed', [], null)
    expect((fetchMock.mock.calls[0][1].headers as Record<string, string>)['If-Match']).toBeUndefined()
  })

  it('turns problem bodies into ApiProblem', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(412, {
      status: 412, errorCode: 'ERR_PRECONDITION_FAILED', currentVersion: 'v9', detail: 'changed',
    })))
    const e = await ruleEditorApi.putEntityMatchers('fixture', 'feed', [], 'v1').catch(x => x)
    expect(e).toBeInstanceOf(ApiProblem)
    expect(isProblem(e, 412)).toBe(true)
    expect(isProblem(e, 409)).toBe(false)
    expect((e as ApiProblem).errorCode).toBe('ERR_PRECONDITION_FAILED')
    expect((e as ApiProblem).body?.currentVersion).toBe('v9')
  })

  it('keeps a problem with a non-JSON body', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response('boom', { status: 502 })))
    const e = (await ruleEditorApi.getIndexPlan('feed').catch(x => x)) as ApiProblem
    expect(e.status).toBe(502)
    expect(e.body).toBeNull()
    expect(e.errorCode).toBeNull()
  })

  it('exposes the reason and the indexed field', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(400, {
      errorCode: 'ERR_VALIDATION', errors: [{ field: 'entities.fixture[1].idExpression', message: 'required' }],
    })))
    const e = (await ruleEditorApi.preview('feed', {}, { session: SID }).catch(x => x)) as ApiProblem
    expect(e.field).toBe('entities.fixture[1].idExpression')
    expect(e.reason).toBeNull()
  })

  it.each([
    [409, 'ERR_CONFLICT', 'superseded'],
    [410, 'ERR_SAMPLE_EXPIRED', 'sample-expired'],
    [503, 'ERR_UPSTREAM_UNAVAILABLE', 'stamp-not-registered'],
  ])('reads reason of %i', async (status, errorCode, reason) => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(status, { errorCode, reason })))
    const e = (await ruleEditorApi.putIndexFields('feed', [], null).catch(x => x)) as ApiProblem
    expect(e.reason).toBe(reason)
    expect(isProblem(e, status)).toBe(true)
  })

  it('sends the preview session header', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, { messages: [] }))
    vi.stubGlobal('fetch', fetchMock)
    await ruleEditorApi.preview('feed', { sample: 500, spread: 'newest' }, { session: SID.toUpperCase() })
    const init = fetchMock.mock.calls[0][1] as RequestInit
    expect((init.headers as Record<string, string>)[PREVIEW_SESSION_HEADER]).toBe(SID.toUpperCase())
    expect(PREVIEW_SESSION_HEADER).toBe('X-Joxette-Preview-Session')
    expect(JSON.parse(init.body as string)).toEqual({ sample: 500, spread: 'newest' })
  })

  it('generates a UUID session', () => {
    expect(newPreviewSession()).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/)
  })

  it('puts index fields conditionally and reads the plan', async () => {
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(respond(200, [{ name: 'a', source: 'value', expression: '$.a', type: 'long' }], { ETag: '"f2"' }))
      .mockResolvedValueOnce(respond(200, { enabled: true, stamp: 's', fields: [], entities: [], variantShredding: false, fieldsVersion: 'f2', storedFields: [] }))
    vi.stubGlobal('fetch', fetchMock)
    const put = await ruleEditorApi.putIndexFields('feed', [{ name: 'a', source: 'value', expression: '$.a', type: 'long' }], 'f1')
    expect(put).toEqual({ version: 'f2', items: [{ name: 'a', source: 'value', expression: '$.a', type: 'long' }] })
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/topics\/feed\/index\/fields$/)
    expect((fetchMock.mock.calls[0][1].headers as Record<string, string>)['If-Match']).toBe('"f1"')
    const plan = await ruleEditorApi.getIndexPlan('feed')
    expect(plan.fieldsVersion).toBe('f2')
    expect(String(fetchMock.mock.calls[1][0])).toMatch(/\/v1\/topics\/feed\/index$/)
  })

  it('fetches a sampled record through the timeline record endpoint', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, { value: '{"a":1}', headers: [{ key: 'h', value: 'v' }] }))
    vi.stubGlobal('fetch', fetchMock)
    const r = await ruleEditorApi.record('feed', { kind: 'topics', topics: ['feed'] }, { partition: 2, offset: 7, timestamp: '2026-01-01T00:00:00Z' })
    expect(r).toEqual({ value: '{"a":1}', headers: [{ key: 'h', value: 'v' }] })
    const u = String(fetchMock.mock.calls[0][0])
    expect(u).toContain('/timeline/record')
    expect(u).toContain('partition=2')
    expect(u).toContain('offset=7')
  })

  it('rejects a non-UUID session without calling the server, and omits the header when none', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, { messages: [] }))
    vi.stubGlobal('fetch', fetchMock)
    await expect(ruleEditorApi.preview('feed', {}, { session: 'abc' })).rejects.toThrow(/UUID/)
    expect(fetchMock).not.toHaveBeenCalled()
    await ruleEditorApi.preview('feed', {})
    expect((fetchMock.mock.calls[0][1].headers as Record<string, string>)[PREVIEW_SESSION_HEADER]).toBeUndefined()
  })

  it('reads tagging rules as a bare array with the version from the ETag', async () => {
    const rule = { topic: 'feed', id: 3, ordinal: 0, messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null }
    const fetchMock = vi.fn().mockResolvedValue(respond(200, [rule], { ETag: '"t1"' }))
    vi.stubGlobal('fetch', fetchMock)
    expect(await ruleEditorApi.getTaggingRules('feed.v1')).toEqual({ version: 't1', items: [rule] })
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/topics\/feed\.v1\/matchers$/)
  })

  it('refuses tagging rules without an ETag (a later PUT must not become unconditional)', async () => {
    vi.stubGlobal('fetch', vi.fn().mockImplementation(async () => respond(200, [])))
    await expect(ruleEditorApi.getTaggingRules('feed')).rejects.toThrow(/ETag/)
    await expect(ruleEditorApi.putTaggingRules('feed', [], 't1')).rejects.toThrow(/ETag/)
  })

  it('puts tagging rules with If-Match and takes the new version from the ETag', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, [], { ETag: '"t2"' }))
    vi.stubGlobal('fetch', fetchMock)
    const entries = [{ labelFrom: 'firstKey' as const, idSource: 'value' as const, idExpression: null }]
    expect(await ruleEditorApi.putTaggingRules('feed', entries, 't1')).toEqual({ version: 't2', items: [] })
    const init = fetchMock.mock.calls[0][1] as RequestInit
    expect(init.method).toBe('PUT')
    expect((init.headers as Record<string, string>)['If-Match']).toBe('"t1"')
    expect(JSON.parse(init.body as string)).toEqual(entries)
  })

  it('reads the stored index fields with their version from the plan', async () => {
    const stored = [{ name: 'a', source: 'value', expression: '$.a', type: 'long' }]
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(200, {
      enabled: true, stamp: 's', fields: [], entities: [], variantShredding: false, fieldsVersion: 'f1', storedFields: stored,
    })))
    expect(await ruleEditorApi.getIndexFields('feed')).toEqual({ version: 'f1', items: stored })
  })

  it('refuses a plan without fieldsVersion (an older backend: no conditional save possible)', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(200, { enabled: true, stamp: null, fields: [], entities: [], variantShredding: false })))
    await expect(ruleEditorApi.getIndexFields('feed')).rejects.toThrow(/fieldsVersion/)
  })

  it('throws when a PUT answers without an ETag', async () => {
    vi.stubGlobal('fetch', vi.fn().mockImplementation(async () => respond(200, [])))
    await expect(ruleEditorApi.putEntityMatchers('t', 'f', [], 'v1')).rejects.toThrow(/ETag/)
    await expect(ruleEditorApi.putIndexFields('f', [], 'v1')).rejects.toThrow(/ETag/)
  })

  it('exposes the first field message', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(400, { errors: [{ field: 'fields[0].name', message: 'bad name' }] })))
    const e = (await ruleEditorApi.putIndexFields('f', [], null).catch(x => x)) as ApiProblem
    expect(e.fieldMessage).toBe('bad name')
  })
})
