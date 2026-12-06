import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { telemetryApi, encodeTags, encodeSeriesKey, seriesId, TelemetryUnavailableError } from './telemetry'
import { telemetryStatusStore } from '../stores/telemetryStatus'

function jsonResponse(status: number, body: unknown, contentType = 'application/json'): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': contentType } })
}

const unavailable = {
  type: 'https://joxette.dev/problems/upstream-unavailable', title: 'Upstream Unavailable', status: 503,
  detail: 'Telemetry unavailable: connection refused', errorCode: 'ERR_UPSTREAM_UNAVAILABLE',
}

describe('telemetry api', () => {
  const originalFetch = globalThis.fetch
  beforeEach(() => { telemetryStatusStore.setState(() => ({ available: true, detail: null })) })
  afterEach(() => { globalThis.fetch = originalFetch })

  it('encodes tags sorted by key and derives a stable series id', () => {
    expect(encodeTags({ topic: 'orders', instance: 'h:1' })).toBe('instance=h:1,topic=orders')
    expect(seriesId({ name: 'joxette.messages.written', tags: {} })).toBe('joxette.messages.written')
    expect(seriesId({ name: 'm', tags: { topic: 'orders' } })).toBe('m|topic=orders')
    expect(seriesId({ name: 'm', tags: {}, agg: 'avg' })).toBe('m')
    expect(seriesId({ name: 'm', tags: {}, agg: 'sum' })).toBe('m||sum')
    expect(seriesId({ name: 'm', tags: { topic: 'orders' }, agg: 'max' })).toBe('m|topic=orders|max')
  })

  it('requests a series with ISO times and the step in seconds', async () => {
    const fetchMock = vi.fn().mockResolvedValue(jsonResponse(200, { buckets: [] }))
    globalThis.fetch = fetchMock as unknown as typeof fetch

    await telemetryApi.series({ name: 'joxette.messages.written', tags: { topic: 'orders' } },
      Date.UTC(2026, 11, 5, 10), Date.UTC(2026, 11, 5, 11), 30)

    const u = new URL(fetchMock.mock.calls[0][0] as string)
    expect(u.pathname).toBe('/v1/telemetry/metrics/series')
    expect(u.searchParams.get('name')).toBe('joxette.messages.written')
    expect(u.searchParams.get('tags')).toBe('topic=orders')
    expect(u.searchParams.get('from')).toBe('2026-12-05T10:00:00.000Z')
    expect(u.searchParams.get('to')).toBe('2026-12-05T11:00:00.000Z')
    expect(u.searchParams.get('step')).toBe('30')
    expect(u.searchParams.has('agg')).toBe(false)
  })

  it('passes agg on the series request when the spec has one', async () => {
    const fetchMock = vi.fn().mockResolvedValue(jsonResponse(200, { buckets: [] }))
    globalThis.fetch = fetchMock as unknown as typeof fetch

    await telemetryApi.series({ name: 'joxette.consumer.lag', tags: {}, agg: 'sum' }, 0, 60_000, 10)

    expect(new URL(fetchMock.mock.calls[0][0] as string).searchParams.get('agg')).toBe('sum')
  })

  it('encodes stream keys and repeats the series parameter on one stream URL', () => {
    expect(encodeSeriesKey({ name: 'joxette.consumer.lag', tags: {} }, 10)).toBe('joxette.consumer.lag||10')
    expect(encodeSeriesKey({ name: 'm', tags: { topic: 'orders', instance: 'h:1' } }, 30)).toBe('m|instance=h:1,topic=orders|30')
    expect(encodeSeriesKey({ name: 'joxette.consumer.lag', tags: {}, agg: 'sum' }, 10)).toBe('joxette.consumer.lag||10|sum')
    expect(encodeSeriesKey({ name: 'm', tags: { topic: 'orders' }, agg: 'max' }, 30)).toBe('m|topic=orders|30|max')
    expect(encodeSeriesKey({ name: 'joxette.write', tags: {}, agg: 'avg' }, 10)).toBe('joxette.write||10')

    const u = new URL(telemetryApi.metricsStreamUrl(['m|topic=orders|10', 'joxette.consumer.lag||10']))
    expect(u.pathname).toBe('/v1/telemetry/metrics/stream')
    expect(u.searchParams.getAll('series')).toEqual(['m|topic=orders|10', 'joxette.consumer.lag||10'])
    expect(telemetryApi.flowStreamUrl()).toMatch(/\/v1\/telemetry\/flow\/stream$/)
  })

  it('maps 503 ERR_UPSTREAM_UNAVAILABLE to TelemetryUnavailableError and marks telemetry unavailable', async () => {
    globalThis.fetch = vi.fn().mockResolvedValue(jsonResponse(503, unavailable, 'application/problem+json')) as unknown as typeof fetch

    await expect(telemetryApi.flow(0, 60_000)).rejects.toBeInstanceOf(TelemetryUnavailableError)
    expect(telemetryStatusStore.state).toEqual({ available: false, detail: 'Telemetry unavailable: connection refused' })
  })

  it('marks telemetry available again after a successful call', async () => {
    telemetryStatusStore.setState(() => ({ available: false, detail: 'x' }))
    globalThis.fetch = vi.fn().mockResolvedValue(jsonResponse(200, [])) as unknown as typeof fetch

    await telemetryApi.traces(0, 60_000)
    expect(telemetryStatusStore.state.available).toBe(true)
  })

  it('keeps other errors as plain errors', async () => {
    globalThis.fetch = vi.fn().mockResolvedValue(jsonResponse(400, { status: 400, errorCode: 'ERR_VALIDATION', detail: "Invalid value for 'step'" })) as unknown as typeof fetch

    const err = await telemetryApi.series({ name: 'm', tags: {} }, 0, 1000, 5).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(TelemetryUnavailableError)
    expect((err as Error).message).toContain("Invalid value for 'step'")
    expect(telemetryStatusStore.state.available).toBe(true)
  })
})
